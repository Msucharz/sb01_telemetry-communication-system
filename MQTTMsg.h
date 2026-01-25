#ifndef MQTTMSG_H
#define MQTTMSG_H
#include <stdint.h>
#define OK 0

/* message does not conform to MQTT standard*/
#define MALFORMED_MQTT_MESSAGE 1

/* non-MQTT-related error */
#define MISC_ERROR -1
#define UNSUPPORTED_MESSAGE_TYPE 2
#define UNSUPPORTED_QOS 3
#define UNSUPPORTED_CF 4
#define UNSUPPORTED_PROTOCOL_VERSION 5
#define UNSUPPORTED_REASON_CODE 6

#define MAX_TOPIC_LENGTH 256
#define MAX_PAYLOAD_SIZE 256

#define CONNECT(msg) msg->MQTTMsgUnion.CONNECT
#define CONNACK(msg) msg->MQTTMsgUnion.CONNACK
#define PUBLISH(msg) msg->MQTTMsgUnion.PUBLISH
#define PUBACK(msg) msg->MQTTMsgUnion.PUBACK
#define SUBSCRIBE(msg) msg->MQTTMsgUnion.SUBSCRIBE
#define SUBACK(msg) msg->MQTTMsgUnion.SUBACK
#define UNSUBSCRIBE(msg) msg->MQTTMsgUnion.UNSUBSCRIBE
#define UNSUBACK(msg) msg->MQTTMsgUnion.UNSUBACK
#define PINGREQ(msg) msg->MQTTMsgUnion.PINGREQ
#define PINGRESP(msg) msg->MQTTMsgUnion.PINGRESP
#define DISCONNECT(msg) msg->MQTTMsgUnion.DISCONNECT
#define AUTH(msg) msg->MQTTMsgUnion.AUTH

typedef enum MQTTTypes {
    CONNECT = 0x10,
    CONNACK = 0x20,
    PUBLISH = 0x30,
    PUBACK = 0x40,
    SUBSCRIBE = 0x82,
    SUBACK = 0x90,
    UNSUBSCRIBE = 0xA2,
    UNSUBACK = 0xB0,
    PINGREQ = 0xC0,
    PINGRESP = 0xD0,
    DISCONNECT = 0xE0,
    AUTH = 0xF0
} MQTTTypes;

typedef struct MQTTMsg {
    uint8_t type;  // Indicates the type of MQTT message
    uint64_t length;        // Length of the remaining message
    union {
        struct {
            uint8_t protocolLevel;
            uint8_t connectFlags;
            uint16_t keepAlive;
            // other fields specific to CONNECT message, maybe I will get around to implementing actual AUTH? Probably not.
        } CONNECT;

        struct {
            uint8_t connackFlags;
            uint8_t returnCode;
            // other fields specific to CONNACK message
        } CONNACK;

        struct {
            char topic[MAX_TOPIC_LENGTH];
            uint16_t packetId;
            uint8_t* payload[MAX_PAYLOAD_SIZE];
            uint64_t payloadSize;  // payload needs to have a specified size, because it is not terminated in any verifiable way
            // other fields specific to PUBLISH message
        } PUBLISH;

        struct {
            uint16_t packetId;
            uint8_t reasonCode;
            // other fields specific to PUBACK message
        } PUBACK;

        struct {
            uint16_t packetId;
            char topic[MAX_TOPIC_LENGTH];
            // other fields specific to SUBSCRIBE message
        } SUBSCRIBE;

        struct {
            uint16_t packetId;
            uint8_t reasonCode;
            // other fields specific to SUBACK message
        } SUBACK;

        struct {
            uint16_t packetId;
            char topic[MAX_TOPIC_LENGTH];
            // other fields specific to UNSUBSCRIBE message
        } UNSUBSCRIBE;

        struct {    
            uint16_t packetId;
            uint8_t reasonCode;
            // other fields specific to UNSUBACK message
        } UNSUBACK;

        struct {
            uint8_t reasonCode;
            // other fields specific to DISCONNECT message
        } DISCONNECT;
        
        struct {
            uint8_t reasonCode;
            // other fields specific to AUTH message
        } AUTH;

        // Additional MQTT message types can be added here
    } MQTTMsgUnion;
} MQTTMsg;

// forward function definitions:

int encodeLength(uint64_t length, uint8_t* buffer, uint64_t* encodedBytes);
int decodeLength(uint64_t* length, uint8_t* buffer, uint8_t* decodedBytes);
int encodeMQTTMsg(MQTTMsg* msg, uint8_t* messageBuffer, uint64_t* messageBufferEncodedLength);
int decodeMQTTMsg(uint8_t* messageBuffer, uint64_t messageBufferLength, MQTTMsg* msg);
int calculateRemainingLength(MQTTMsg* msg, uint64_t* length);

#endif 