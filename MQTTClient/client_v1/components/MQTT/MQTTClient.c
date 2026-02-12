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


void createSubscriber(void* args){
    MQTTMsg m;
    MQTTMsg* msg = &m;
    uint8_t bytebuf[sizeof(MQTTMsg)];
    uint64_t outputLength = 0;
    uint16_t currPacketID = 0;
    int exitcode = 0;
    SubscriberArgs* subargs = (SubscriberArgs*)args;

    // create CONNECT msg
    msg->type = CONNECT;
    CONNECT(msg).protocolLevel=0x05;
    CONNECT(msg).connectFlags=0x02;
    CONNECT(msg).keepAlive=0x0000;
    calculateRemainingLength(msg, &outputLength);

    // send CONNECT msg
    exitcode = encodeMQTTMsg(msg, bytebuf, &outputLength);
    if (exitcode) {
        xTaskNotify(subargs->parentHandle, exitcode, eSetValueWithOverwrite);
        vTaskDelete(NULL);
    }
    send(subargs->socketHandle, bytebuf, outputLength, 0);

    // try to recieve CONNACK
    recv(subargs->socketHandle, bytebuf, sizeof(MQTTMsg), 0);
    exitcode = decodeMQTTMsg(bytebuf, outputLength, msg);
    if (exitcode) {
        xTaskNotify(subargs->parentHandle, exitcode, eSetValueWithOverwrite);
        vTaskDelete(NULL);
    }
    if (validateACK(msg)) {
        xTaskNotify(subargs->parentHandle, MISC_ERROR, eSetValueWithOverwrite);
        vTaskDelete(NULL);
    } // maybe when nonzero reason codes are implemented this will do more than just die

    // create SUBSCRIBE msg
    msg->type = SUBSCRIBE;
    exitcode = getPacketID(&currPacketID);
    if (exitcode) {
        xTaskNotify(subargs->parentHandle, exitcode, eSetValueWithOverwrite);
        vTaskDelete(NULL);
    }
    SUBSCRIBE(msg).packetId = currPacketID;
    strcpy(subargs->topic, SUBSCRIBE(msg).topic);

    // send SUBSCRIBE msg
    exitcode = encodeMQTTMsg(msg, bytebuf, &outputLength);
    if (exitcode) {
        xTaskNotify(subargs->parentHandle, exitcode, eSetValueWithOverwrite);
        vTaskDelete(NULL);
    }
    send(subargs->socketHandle, bytebuf, outputLength, 0);

    // try to recieve SUBACK
    recv(subargs->socketHandle, bytebuf, sizeof(MQTTMsg), 0);
    decodeMQTTMsg(bytebuf, outputLength, msg);
    if (exitcode) {
        xTaskNotify(subargs->parentHandle, exitcode, eSetValueWithOverwrite);
        vTaskDelete(NULL);
    }
    if (validateACK(msg)) {
        xTaskNotify(subargs->parentHandle, MISC_ERROR, eSetValueWithOverwrite);
        vTaskDelete(NULL);
    } // maybe when nonzero reason codes are implemented this will do more than just die
    releasePacketID(currPacketID);

    while (1){
        // wait on pause
        xSemaphoreGive(subargs->pause);
        xSemaphoreTake(subargs->pause, portMAX_DELAY);
        // try to recieve pending changes
        exitcode = recv(subargs->socketHandle, bytebuf, outputLength, 0);
        // continue if timeout
        if (exitcode) continue;
        decodeMQTTMsg(bytebuf, outputLength, msg);
        if (exitcode) {
            xTaskNotify(subargs->parentHandle, exitcode, eSetValueWithOverwrite);
            vTaskDelete(NULL);
        }
        // callback with new data
        xSemaphoreTake(subargs->mutex, portMAX_DELAY);
        (*subargs->callback)(PUBLISH(msg).payload, PUBLISH(msg).payloadSize);
        xSemaphoreGive(subargs->mutex);
        // send out PUBACK
        currPacketID = PUBLISH(msg).packetId;
        msg->type = PUBACK;
        PUBACK(msg).packetId = currPacketID;
        PUBACK(msg).reasonCode = 0x00;
        encodeMQTTMsg(msg, bytebuf, &outputLength);
        send(subargs->socketHandle, bytebuf, outputLength, 0);
    }

    xTaskNotify(subargs->parentHandle, 0, eSetValueWithOverwrite);
    vTaskDelete( NULL );
}

void createPublisher(void* args){
    MQTTMsg m;
    MQTTMsg* msg = &m;
    uint8_t bytebuf[sizeof(MQTTMsg)];
    void* oldData;
    uint64_t outputLength = 0;
    uint64_t oldDataSize = 0;
    int exitcode = 0;
    PublisherArgs* pubargs = (PublisherArgs*)args;

    // create CONNECT msg
    msg->type = CONNECT;
    CONNECT(msg).protocolLevel=0x05;
    CONNECT(msg).connectFlags=0x02;
    CONNECT(msg).keepAlive=0x0000;
    calculateRemainingLength(msg, &outputLength);

    // send CONNECT msg
    exitcode = encodeMQTTMsg(msg, bytebuf, &outputLength);
    if (exitcode) {
        xTaskNotify(pubargs->parentHandle, exitcode, eSetValueWithOverwrite);
        vTaskDelete(NULL);
    }
    send(pubargs->socketHandle, bytebuf, outputLength, 0);

    // try to recieve CONNACK
    recv(pubargs->socketHandle, bytebuf, sizeof(MQTTMsg)-1, 0);
    exitcode = decodeMQTTMsg(bytebuf, outputLength, msg);
    if (exitcode) {
        xTaskNotify(pubargs->parentHandle, exitcode, eSetValueWithOverwrite);
        vTaskDelete(NULL);
    }
    if (validateACK(msg)) {
        xTaskNotify(pubargs->parentHandle, MISC_ERROR, eSetValueWithOverwrite);
        vTaskDelete(NULL);
    } // maybe when nonzero reason codes are implemented this will do more than just die

    // main publisher loop
    oldData = malloc(MAX_PAYLOAD_SIZE);
    while (1){
        // wait on pause
        xSemaphoreGive(pubargs->pause);
        xSemaphoreTake(pubargs->pause, portMAX_DELAY);
        // check for new data
        xSemaphoreTake(pubargs->mutex, portMAX_DELAY);
        if (pubargs->dataSize > MAX_PAYLOAD_SIZE) {
            free(oldData);
            xSemaphoreGive(pubargs->mutex);
            xTaskNotify(pubargs->parentHandle, MISC_ERROR, eSetValueWithOverwrite);
            vTaskDelete(NULL);
        }
        if (memcmp(oldData, pubargs->data, MAX_PAYLOAD_SIZE) != 0 || oldDataSize != pubargs->dataSize){
            memcpy(oldData, pubargs->data, pubargs->dataSize);
            oldDataSize = pubargs->dataSize;
            // create PUBLISH msg
            msg->type = PUBLISH;
            exitcode = getPacketID(&PUBLISH(msg).packetId);
            if (exitcode) {
                xTaskNotify(pubargs->parentHandle, exitcode, eSetValueWithOverwrite);
                vTaskDelete(NULL);
            }
            strcpy(PUBLISH(msg).topic, pubargs->topic);
            memcpy(PUBLISH(msg).payload, pubargs->data, pubargs->dataSize);
            PUBLISH(msg).payloadSize = pubargs->dataSize;
            // encode message
            exitcode = encodeMQTTMsg(msg, bytebuf, &outputLength);
            if (exitcode){
                free(oldData);
                xSemaphoreGive(pubargs->mutex);
                xTaskNotify(pubargs->parentHandle, exitcode, eSetValueWithOverwrite);
                vTaskDelete(NULL);
            }
            send(pubargs->socketHandle, bytebuf, outputLength, 0);
            // try to recieve PUBACK msg
            recv(pubargs->socketHandle, bytebuf, sizeof(MQTTMsg)-1, 0);
            exitcode = decodeMQTTMsg(bytebuf, outputLength, msg);
            if (exitcode) {
                free(oldData);
                xSemaphoreGive(pubargs->mutex);
                xTaskNotify(pubargs->parentHandle, exitcode, eSetValueWithOverwrite);
                vTaskDelete(NULL);
            }
            if (validateACK(msg)) {
                free(oldData);
                xSemaphoreGive(pubargs->mutex);
                xTaskNotify(pubargs->parentHandle, exitcode, eSetValueWithOverwrite); // maybe when nonzero reason codes are implemented this will do more than just die
                vTaskDelete(NULL);
            }
        }
        xSemaphoreGive(pubargs->mutex);
    }
    vTaskDelete( NULL );
}