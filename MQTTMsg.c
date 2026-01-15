#include "MQTTClient.h"
#include <stdlib.h>
#include <string.h>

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

int decodeLength(uint64_t* length, uint8_t* buffer, uint8_t* decodedBytes) {
    uint64_t calculatedLength = 0;
    int mult = 1;
    int iter = 0;
    uint8_t byte = 0;
    do {
        byte = buffer[iter];
        calculatedLength += (byte & 0x7F) * mult;
        mult *= 128;
        iter++;
        if (iter > 4) {
            // malformed message
            return MQTT_MALFORMED_MESSAGE;
        }
    } while (byte & 0x80);

    *length = calculatedLength;
    *decodedBytes = iter;
    return OK;
}


/* encode the provided MQTTMsg into provided buffer according to MQTT 5.0 spec (almost) */
int encodeMQTTMsg(MQTTMsg* msg, uint8_t* messageBuffer, uint64_t* messageBufferEncodedLength) {
    uint64_t lengthEncodedBytes = 0;
    uint8_t* lengthBuffer = (uint8_t*)malloc(4);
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

            break;

        case CONNACK:
            // encode connect flags
            messageBuffer[messageBufferIndex++] = CONNACK(msg).connectFlags;

            // encode return code
            messageBuffer[messageBufferIndex++] = CONNACK(msg).returnCode;

            break;

        case PUBLISH:
            // encode topic length
            if (strlen(PUBLISH(msg).topic) > 0xFFFF) {
                return MQTT_MALFORMED_MESSAGE; // topic length exceeds maximum
            }
            messageBuffer[messageBufferIndex++] = (uint8_t)(strlen(PUBLISH(msg).topic) & 0x0000FF00); // MSB
            messageBuffer[messageBufferIndex++] = (uint8_t)(strlen(PUBLISH(msg).topic) & 0x000000FF); // LSB

            // encode topic
            memcpy(&messageBuffer[messageBufferIndex], PUBLISH(msg).topic, strlen(PUBLISH(msg).topic));
            messageBufferIndex += strlen(PUBLISH(msg).topic);

            // encode packet ID
            memcpy(&messageBuffer[messageBufferIndex], &PUBLISH(msg).packetId, sizeof(PUBLISH(msg).packetId));
            messageBufferIndex += sizeof(PUBLISH(msg).packetId);

            // encode property length (assuming zero becuz I have not implemented them (and don't plan to))
            messageBuffer[messageBufferIndex++] = 0x00;

            // encode payload
            memcpy(&messageBuffer[messageBufferIndex], PUBLISH(msg).payload, msg->length - (messageBufferIndex - 1 - lengthEncodedBytes));
            messageBufferIndex += msg->length - (messageBufferIndex - 1 - lengthEncodedBytes);

            break;

        case PUBACK:
            // encode packet ID
            memcpy(&messageBuffer[messageBufferIndex], &PUBACK(msg).packetId, sizeof(PUBACK(msg).packetId));
            messageBufferIndex += sizeof(PUBACK(msg).packetId);

            // encode reason code
            messageBuffer[messageBufferIndex++] = PUBACK(msg).reasonCode;

            break;

        case SUBSCRIBE:
            // encode packet ID
            memcpy(&messageBuffer[messageBufferIndex], &SUBSCRIBE(msg).packetId, sizeof(SUBSCRIBE(msg).packetId));
            messageBufferIndex += sizeof(SUBSCRIBE(msg).packetId);

            // encode property length
            messageBuffer[messageBufferIndex++] = 0x00; // again, not dealing with properties for now

            // encode topic
            if (strlen(SUBSCRIBE(msg).topic) > 0xFFFF) {
                return MQTT_MALFORMED_MESSAGE;  // topic too long to encode
            }
            messageBuffer[messageBufferIndex++] = (uint8_t)(strlen(SUBSCRIBE(msg).topic) & 0x0000FF00); // MSB
            messageBuffer[messageBufferIndex++] = (uint8_t)(strlen(SUBSCRIBE(msg).topic) & 0x000000FF); // LSB
            memcpy(&messageBuffer[messageBufferIndex], SUBSCRIBE(msg).topic, strlen(SUBSCRIBE(msg).topic));
            messageBufferIndex += strlen(SUBSCRIBE(msg).topic);

            // encode subscription options
            messageBuffer[messageBufferIndex++] = 0x00;  // not dealing with that for now

            break;
        case SUBACK:
            // encode packet ID
            memcpy(&messageBuffer[messageBufferIndex], &SUBACK(msg).packetId, sizeof(SUBACK(msg).packetId));
            messageBufferIndex += sizeof(SUBACK(msg).packetId);

            // encode reason code
            messageBuffer[messageBufferIndex++] = SUBACK(msg).reasonCode;

            break;
        case UNSUBSCRIBE:
            // encode packet ID
            memcpy(&messageBuffer[messageBufferIndex], &UNSUBSCRIBE(msg).packetId, sizeof(UNSUBSCRIBE(msg).packetId));
            messageBufferIndex += sizeof(UNSUBSCRIBE(msg).packetId);

            // encode property length
            messageBuffer[messageBufferIndex++] = 0x00; // no properties

            // encode topic
            if (strlen(UNSUBSCRIBE(msg).topic) > 0xFFFF) {
                return MQTT_MALFORMED_MESSAGE;  // topic too long to encode
            }
            messageBuffer[messageBufferIndex++] = (uint8_t)(strlen(UNSUBSCRIBE(msg).topic) & 0x0000FF00); // MSB
            messageBuffer[messageBufferIndex++] = (uint8_t)(strlen(UNSUBSCRIBE(msg).topic) & 0x000000FF); // LSB
            memcpy(&messageBuffer[messageBufferIndex], UNSUBSCRIBE(msg).topic, strlen(UNSUBSCRIBE(msg).topic));
            messageBufferIndex += strlen(UNSUBSCRIBE(msg).topic);

            break;
        case UNSUBACK:
            // encode packet ID
            memcpy(&messageBuffer[messageBufferIndex], &UNSUBACK(msg).packetId, sizeof(UNSUBACK(msg).packetId));
            messageBufferIndex += sizeof(UNSUBACK(msg).packetId);

            // encode reason code
            messageBuffer[messageBufferIndex++] = UNSUBACK(msg).reasonCode;

            break;
        case PINGREQ:
            // Implement PINGREQ message encoding, otherwise known as do absolutely jack
            break;
        case PINGRESP:
            // Implement PINGRESP message encoding, otherwise known as do absolutely jack again
            break;
        case DISCONNECT:
            // encode reason code
            messageBuffer[messageBufferIndex++] = DISCONNECT(msg).reasonCode;

            break;
        case AUTH:
            // encode reason code
            messageBuffer[messageBufferIndex++] = AUTH(msg).reasonCode;

            break;
        default:
            // ya done fucked it somehow
            return MQTT_MALFORMED_MESSAGE;
    }
    // return total encoded length
    *messageBufferEncodedLength = messageBufferIndex;
    return OK;
}



int decodeMQTTMsg(uint8_t* messageBuffer, uint64_t messageBufferLength, MQTTMsg* msg) {
    int messageBufferIndex = 0;
    int exitcode = 0;
    uint8_t decodedType = messageBuffer[messageBufferIndex++];

    // check if decoded type is proper MQTT message type
    switch (decodedType){
        case CONNECT:
            break;
        case CONNACK:
            break;
        case PUBLISH:
            break;
        case PUBACK:
            break;
        case SUBSCRIBE:
            break;
        case SUBACK:
            break;
        case UNSUBSCRIBE:
            break;
        case UNSUBACK:
            break;
        case PINGREQ:
            break;
        case PINGRESP:
            break;
        case DISCONNECT:
            break;
        case AUTH:
            break;
        default:
            if (decodedType & 0xF0 == PUBLISH & 0xF0){
                // handle weird publish flags, for now just die on QoS 2 and ignore the rest
                if (decodedType & 0x06 == 6) return MQTT_MALFORMED_MESSAGE;
                else decodedType = PUBLISH;
            } 
            return MQTT_MALFORMED_MESSAGE;
    }
    msg->type = decodedType;

    // decode remaining length
    uint8_t* lengthBuffer = (uint8_t)calloc(4, sizeof(uint8_t));
    memcpy(messageBuffer[messageBufferIndex], lengthBuffer, 4);
    uint64_t decodedLength = 0;
    uint8_t decodedBytes = 0;
    exitcode = decodeLength(&decodedLength, lengthBuffer, decodedBytes);
    if (exitcode) {
        // malformed MQTT message
        return MQTT_MALFORMED_MESSAGE;
    }
    messageBufferIndex += decodedBytes;

    // decode the rest of the message depending on type
    switch (msg->type)
    {
    case CONNECT:
        /* code */
        break;
    case CONNACK:
        /* code */
        break;
    case PUBLISH:
        /* code */
        break;
    case PUBACK:        
        /* code */
        break;
    case SUBSCRIBE:
        /* code */
        break;
    case SUBACK:
        /* code */
        break;
    case UNSUBSCRIBE:
        /* code */
        break;
    case UNSUBACK:
        /* code */
        break;
    case PINGREQ:
        /* code */
        break;
    case PINGRESP:
        /* code */
        break;
    case DISCONNECT:
        /* code */
        break;
    case AUTH:
        /* code */
        break;
    default:
        // technically can't happen but you just never know
        return MISC_ERROR;
    }

    return OK;
}
