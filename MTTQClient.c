#include "MQTTClient.h"
#include <memory.h>

/* encode the remaining length according to MQTT 5.0 spec */
int encodeLength(uint64_t length, uint8_t* buffer, uint64_t* encodedBytes) {
    uint8_t index = 0;
    do {
        uint8_t byte = length % 128;
        length /= 128;
        if (length > 0) {
            byte |= 0x80;  // Set the continuation bit
        }
        buffer[index++] = byte;
    } while (length > 0 && index < 4);  // MQTT length encoding uses up to 4 bytes

    if (length > 0) {
        return MQTT_MALFORMED_MESSAGE;  // Length too large to encode
    }

    *encodedBytes = index;
    return OK;
}


/* encode the provided MQTTMsg into provided buffer according to MQTT 5.0 spec (almost) */
int encodeMQTTMsg(MQTTMsg* msg, uint8_t* messageBuffer, uint64_t* messageBufferEncodedLength) {
    uint64_t lengthEncodedBytes = 0;
    uint8_t* lengthBuffer = (uint8_t)malloc(4);
    int exitcode = 0;
    int messageBufferIndex = 0;
    if (lengthBuffer == NULL) {
        return MISC_ERROR;  // memory allocation fail, nothing we can do
    }

    // encode remaining length to temporary buffer
    exitcode = encodeLength(msg->length, lengthBuffer, &lengthEncodedBytes);
    if (exitcode != OK) {
        free(lengthBuffer);
        return exitcode;
    }

    // encode message type
    messageBuffer[messageBufferIndex++] = msg->type;

    // encode remaining length
    memcpy(&messageBuffer[messageBufferIndex], lengthBuffer, lengthEncodedBytes);
    messageBufferIndex += lengthEncodedBytes;
    free(lengthBuffer);

    switch (msg->type) {
        case CONNECT:
            // encode protocol name into miscBuffer
            messageBuffer[messageBufferIndex++] = 0x00; // MSB length of protocol name
            messageBuffer[messageBufferIndex++] = 0x04; // LSB length of protocol name
            memcpy(&messageBuffer[messageBufferIndex], CONNECT(msg).protocolName, 4);
            messageBufferIndex += strlen(CONNECT(msg).protocolName);

            // encode protocol level
            messageBuffer[messageBufferIndex++] = CONNECT(msg).protocolLevel;

            // encode connect flags
            messageBuffer[messageBufferIndex++] = CONNECT(msg).connectFlags;

            // encode keep alive
            memcpy(&messageBuffer[messageBufferIndex], &CONNECT(msg).keepAlive, sizeof(CONNECT(msg).keepAlive));
            messageBufferIndex += sizeof(CONNECT(msg).keepAlive);

            // return total encoded length
            *messageBufferEncodedLength = messageBufferIndex;
            return OK;
            break;
        case CONNACK:
            // Implement CONNACK message encoding
            return OK;
            break;
        case PUBLISH:
            // Implement PUBLISH message encoding
            return OK;
            break;
        case PUBACK:
            // Implement PUBACK message encoding
            return OK;
            break;
        case SUBSCRIBE:
            // Implement SUBSCRIBE message encoding
            return OK;
            break;
        case SUBACK:
            // Implement SUBACK message encoding
            return OK;
            break;
        case UNSUBSCRIBE:
            // Implement UNSUBSCRIBE message encoding
            return OK;
            break;
        case UNSUBACK:
            // Implement UNSUBACK message encoding
            return OK;
            break;
        case PINGREQ:
            // Implement PINGREQ message encoding
            return OK;
            break;
        case PINGRESP:
            // Implement PINGRESP message encoding
            return OK;
            break;
        case DISCONNECT:
            // Implement DISCONNECT message encoding
            return OK;
            break;
        case AUTH:
            // Implement AUTH message encoding
            return OK;
            break;
        default:
            return MQTT_MALFORMED_MESSAGE;
            break;
    }
}

int decodeMQTTMsg(uint8_t* messageBuffer, uint64_t messageBufferLength, MQTTMsg* msg) {
    return MISC_ERROR;  // not implemented yet
}