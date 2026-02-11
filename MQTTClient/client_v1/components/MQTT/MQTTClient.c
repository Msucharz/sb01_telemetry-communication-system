#include "MQTTClient.h"
#include "MQTTConfig.h"
#include <stdlib.h>
#include <string.h>


uint32_t PacketIDsInUse[MAX_UNIQUE_PACKET_IDS] = {-1};
SemaphoreHandle_t PacketIDMutex;

int init_client(){
    // initialize packet ID mutex
    PacketIDMutex = xSemaphoreCreateMutex();
    return OK;
}

int getPacketID(uint16_t* newPacketId){
    xSemaphoreTake(PacketIDMutex, portMAX_DELAY);
    for (int i=0; i<MAX_UNIQUE_PACKET_IDS; i++){
        if(PacketIDsInUse[i] == -1){
            *newPacketId = i;
            PacketIDsInUse[i] = i;
            xSemaphoreGive(PacketIDMutex);
            return OK;
        }
    }
    xSemaphoreGive(PacketIDMutex);
    return NO_PIDS_LEFT;
}

int releasePacketID(uint16_t packetID){
    xSemaphoreTake(PacketIDMutex, portMAX_DELAY);
    PacketIDsInUse[packetID] = -1;
    xSemaphoreGive(PacketIDMutex);
    return OK;
}


void* createSubscriber(SubscriberArgs* args){
    MQTTMsg m;
    MQTTMsg* msg = &m;
    uint8_t bytebuf[sizeof(MQTTMsg)];
    uint64_t outputLength = 0;
    uint16_t currPacketID = 0;
    int exitcode = 0;

    // create CONNECT msg
    msg->type = CONNECT;
    CONNECT(msg).protocolLevel=0x05;
    CONNECT(msg).connectFlags=0x02;
    CONNECT(msg).keepAlive=0x0000;
    calculateRemainingLength(msg, &outputLength);
    // encodeLength(outputLength, &msg->length, &encodedBytes);

    // send CONNECT msg
    exitcode = encodeMQTTMsg(msg, bytebuf, &outputLength);
    if (exitcode) return (void*)exitcode;
    send(args->socketHandle, bytebuf, outputLength, 0);

    // try to recieve CONNACK
    recv(args->socketHandle, bytebuf, sizeof(MQTTMsg), 0);
    exitcode = decodeMQTTMsg(bytebuf, outputLength, msg);
    if (exitcode) return (void*)exitcode;
    if (validateACK(msg)) return (void*)MISC_ERROR; // maybe when nonzero reason codes are implemented this will do more than just die

    // create SUBSCRIBE msg
    msg->type = SUBSCRIBE;
    exitcode = getPacketID(&currPacketID);
    if (exitcode) return (void*)exitcode;
    SUBSCRIBE(msg).packetId = currPacketID;
    strcpy(args->topic, SUBSCRIBE(msg).topic);

    // send SUBSCRIBE msg
    exitcode = encodeMQTTMsg(msg, bytebuf, &outputLength);
    if (exitcode) return (void*)exitcode;
    send(args->socketHandle, bytebuf, outputLength, 0);

    // try to recieve SUBACK
    recv(args->socketHandle, bytebuf, sizeof(MQTTMsg), 0);
    decodeMQTTMsg(bytebuf, outputLength, msg);
    if (exitcode) return (void*)exitcode;
    if (validateACK(msg)) return (void*)MISC_ERROR; // maybe when nonzero reason codes are implemented this will do more than just die
    releasePacketID(currPacketID);

    while (1){
        // wait on pause
        xSemaphoreGive(args->pause);
        xSemaphoreTake(args->pause, portMAX_DELAY);
        // try to recieve pending changes
        exitcode = recv(args->socketHandle, bytebuf, outputLength, 0);
        // continue if timeout
        if (exitcode) continue;
        decodeMQTTMsg(bytebuf, outputLength, msg);
        if (exitcode) return (void*)exitcode;
        // callback with new data
        xSemaphoreTake(args->mutex, portMAX_DELAY);
        (*args->callback)(PUBLISH(msg).payload, PUBLISH(msg).payloadSize);
        xSemaphoreGive(args->mutex);
        // send out PUBACK
        currPacketID = PUBLISH(msg).packetId;
        msg->type = PUBACK;
        PUBACK(msg).packetId = currPacketID;
        PUBACK(msg).reasonCode = 0x00;
        encodeMQTTMsg(msg, bytebuf, &outputLength);
        send(args->socketHandle, bytebuf, outputLength, 0);
    }

    return (void*)OK;
}

void* createPublisher(PublisherArgs* args){
    MQTTMsg m;
    MQTTMsg* msg = &m;
    uint8_t bytebuf[sizeof(MQTTMsg)];
    void* oldData;
    uint64_t outputLength = 0;
    uint64_t oldDataSize = 0;
    int exitcode = 0;

    // create CONNECT msg
    msg->type = CONNECT;
    CONNECT(msg).protocolLevel=0x05;
    CONNECT(msg).connectFlags=0x02;
    CONNECT(msg).keepAlive=0x0000;
    calculateRemainingLength(msg, &outputLength);
    // encodeLength(outputLength, &msg->length, &encodedBytes);

    // send CONNECT msg
    exitcode = encodeMQTTMsg(msg, bytebuf, &outputLength);
    if (exitcode) return (void*)exitcode;
    send(args->socketHandle, bytebuf, outputLength, 0);

    // try to recieve CONNACK
    recv(args->socketHandle, bytebuf, sizeof(MQTTMsg)-1, 0);
    exitcode = decodeMQTTMsg(bytebuf, outputLength, msg);
    if (exitcode) return (void*)exitcode;
    if (validateACK(msg)) return (void*)MISC_ERROR; // maybe when nonzero reason codes are implemented this will do more than just die

    // main publisher loop
    oldData = malloc(MAX_PAYLOAD_SIZE);
    while (1){
        // wait on pause
        xSemaphoreGive(args->pause);
        xSemaphoreTake(args->pause, portMAX_DELAY);
        // check for new data
        xSemaphoreTake(args->mutex, portMAX_DELAY);
        if (args->dataSize > MAX_PAYLOAD_SIZE) {
            free(oldData);
            xSemaphoreGive(args->mutex);
            return (void*)MISC_ERROR;
        }
        if (memcmp(oldData, args->data, MAX_PAYLOAD_SIZE) != 0 || oldDataSize != args->dataSize){
            memcpy(oldData, args->data, args->dataSize);
            oldDataSize = args->dataSize;
            // create PUBLISH msg
            msg->type = PUBLISH;
            exitcode = getPacketID(&PUBLISH(msg).packetId);
            if (exitcode) return (void*)exitcode;
            strcpy(PUBLISH(msg).topic, args->topic);
            memcpy(PUBLISH(msg).payload, args->data, args->dataSize);
            PUBLISH(msg).payloadSize = args->dataSize;
            // encode message
            exitcode = encodeMQTTMsg(msg, bytebuf, &outputLength);
            if (exitcode){
                free(oldData);
                xSemaphoreGive(args->mutex);
                return (void*)exitcode;
            }
            send(args->socketHandle, bytebuf, outputLength, 0);
            // try to recieve PUBACK msg
            recv(args->socketHandle, bytebuf, sizeof(MQTTMsg)-1, 0);
            exitcode = decodeMQTTMsg(bytebuf, outputLength, msg);
            if (exitcode) {
                free(oldData);
                xSemaphoreGive(args->mutex);
                return (void*)exitcode;
            }
            if (validateACK(msg)) {
                free(oldData);
                xSemaphoreGive(args->mutex);
                return (void*)MISC_ERROR; // maybe when nonzero reason codes are implemented this will do more than just die
            }
        }
        xSemaphoreGive(args->mutex);
    }
    return (void*)OK;
}