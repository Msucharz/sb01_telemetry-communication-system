#include "MQTTClient.h"
#include "MQTTConfig.h"
#include <stdlib.h>
#include <string.h>


PacketIDsInUse[MAX_UNIQUE_PACKET_IDS] = {-1};
u_def_semaphore PacketIDMutex;

int init_client(){
    // initialize packet ID mutex
    (*sem_init)(PacketIDMutex);
    return OK;
}

int getPacketID(uint16_t* newPacketId){
    (*P)(PacketIDMutex);
    for (int i=0; i<MAX_UNIQUE_PACKET_IDS; i++){
        if(PacketIDsInUse[i] == -1){
            *newPacketId = i;
            PacketIDsInUse[i] = i;
            (*V)(PacketIDMutex);
            return OK;
        }
    }
    (*V)(PacketIDMutex);
    return NO_PIDS_LEFT;
}

int releasePacketID(uint16_t packetID){
    (*P)(PacketIDMutex);
    PacketIDsInUse[packetID] = -1;
    (*V)(PacketIDMutex);
    return OK;
}


void* createSubscriber(SubscriberArgs* args){
    MQTTMsg* msg = malloc(sizeof (MQTTMsg));
    uint8_t* bytebuf = malloc(sizeof(MQTTMsg));;
    uint64_t outputLength = 0;
    uint64_t encodedBytes = 0;
    uint16_t respPacketID = 0;
    int exitcode = 0;

    // create CONNECT msg
    msg->type = CONNECT;
    CONNECT(msg).protocolLevel=0x05;
    CONNECT(msg).connectFlags=0x02;
    CONNECT(msg).keepAlive=0x0000;
    calculateRemainingLength(msg, outputLength);
    encodeLength(outputLength, &msg->length, &encodedBytes);

    // send CONNECT msg
    exitcode = encodeMQTTMsg(msg, bytebuf, outputLength);
    if (exitcode) return exitcode;
    (*send)(args->socket, bytebuf, outputLength, 0);

    // try to recieve CONNACK
    (*recv)(args->socket, bytebuf, outputLength, 0);
    exitcode = decodeMQTTMsg(bytebuf, outputLength, msg);
    if (exitcode) return exitcode;
    if (validateACK(msg)) return MISC_ERROR; // maybe when nonzero reason codes are implemented this will do more than just die

    // create SUBSCRIBE msg
    msg->type = SUBSCRIBE;
    exitcode = getPacketID(&SUBSCRIBE(msg).packetId);
    if (exitcode) return exitcode;
    strcpy(args->topic, SUBSCRIBE(msg).topic);

    // send SUBSCRIBE msg
    exitcode = encodeMQTTMsg(msg, bytebuf, outputLength);
    if (exitcode) return exitcode;
    (*send)(args->socket, bytebuf, outputLength, 0);

    // try to recieve SUBACK
    (*recv)(args->socket, bytebuf, outputLength, 0);
    decodeMQTTMsg(bytebuf, outputLength, msg);
    if (exitcode) return exitcode;
    if (validateACK(msg)) return MISC_ERROR; // maybe when nonzero reason codes are implemented this will do more than just die

    while (1){
        // wait on pause
        (*V)(args->pause);
        (*P)(args->pause);
        // try to recieve pending changes
        exitcode = (*recv)(args->socket, bytebuf, outputLength, 0);
        // continue if timeout
        if (exitcode) continue;
        decodeMQTTMsg(bytebuf, outputLength, msg);
        if (exitcode) return exitcode;
        // callback with new data
        (*P)(args->mutex);
        (*args->callback)(PUBLISH(msg).payload, PUBLISH(msg).payloadSize);
        (*V)(args->mutex);
        // send out PUBACK
        respPacketID = PUBLISH(msg).packetId;
        msg->type = PUBACK;
        PUBACK(msg).packetId = respPacketID;
        PUBACK(msg).reasonCode == 0x00;
        encodeMQTTMsg(msg, bytebuf, outputLength);
        (*send)(args->socket, bytebuf, outputLength, 0);
    }

    free(bytebuf);
    free(msg);
    return OK;
}