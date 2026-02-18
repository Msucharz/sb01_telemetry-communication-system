#include "MQTTClient.h"
#include <stdlib.h>
#include <string.h>
#include <stdio.h>

/* encode the remaining length of an MQTT message according to MQTT 5.0 spec */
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
        return MALFORMED_MQTT_MESSAGE;  // Length too large to encode
    }

    *encodedBytes = index;
    return OK;
}

/* decode the remaining length of an MQTT message, store it into 'length', and store the amount of bytes the length occupied into 'decodedBytes'*/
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
            return MALFORMED_MQTT_MESSAGE;
        }
    } while (byte & 0x80);

    *length = calculatedLength;
    *decodedBytes = iter;
    return OK;
}


/* encode the provided MQTTMsg into provided buffer according to MQTT 5.0 spec (almost) */
int encodeMQTTMsg(MQTTMsg* msg, uint8_t* messageBuffer, uint64_t messageBufferSize, uint64_t* messageBufferEncodedLength) {
    uint64_t lengthEncodedBytes = 0;
    uint8_t* lengthBuffer = (uint8_t*)malloc(4);
    int exitcode = 0;
    int messageBufferIndex = 0;
    if (lengthBuffer == NULL) {
        return MISC_ERROR;  // memory allocation fail, nothing we can do
    }
    if (messageBufferSize < msg->length + 2) return BUFFER_OVERFLOW_ERROR;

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
            memcpy(&messageBuffer[messageBufferIndex], "MQTT", 4);
            messageBufferIndex += 4;

            // encode protocol level
            messageBuffer[messageBufferIndex++] = CONNECT(msg).protocolLevel;

            // encode connect flags
            messageBuffer[messageBufferIndex++] = CONNECT(msg).connectFlags;

            // encode keep alive
            memcpy(&messageBuffer[messageBufferIndex], &CONNECT(msg).keepAlive, sizeof(CONNECT(msg).keepAlive));
            messageBufferIndex += sizeof(CONNECT(msg).keepAlive);

            break;

        case CONNACK:
            // encode connection acknowledgement flags
            messageBuffer[messageBufferIndex++] = CONNACK(msg).connackFlags;

            // encode return code
            messageBuffer[messageBufferIndex++] = CONNACK(msg).reasonCode;

            break;

        case PUBLISH:
            // encode topic length
            if (strlen(PUBLISH(msg).topic) > 0xFFFF) {
                return MALFORMED_MQTT_MESSAGE; // topic length exceeds maximum
            }
            messageBuffer[messageBufferIndex++] = ((uint8_t)((strlen(PUBLISH(msg).topic) >> 8) & 0xFF)); // MSB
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
                return MALFORMED_MQTT_MESSAGE;  // topic too long to encode
            }
            messageBuffer[messageBufferIndex++] = (uint8_t)((strlen(SUBSCRIBE(msg).topic) >> 8) & 0xFF); // MSB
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
                return MALFORMED_MQTT_MESSAGE;  // topic too long to encode
            }
            messageBuffer[messageBufferIndex++] = (uint8_t)((strlen(UNSUBSCRIBE(msg).topic) >> 8) & 0xFF); // MSB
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
            return UNSUPPORTED_MESSAGE_TYPE;
    }
    // return total encoded length
    *messageBufferEncodedLength = messageBufferIndex;
    return OK;
}


/* decode an MQTT message from 'messageBuffer' into an MQTTMsg struct*/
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
            if (decodedType == 0x50 || decodedType == 0x62 || decodedType == 0x70){
                // packets PUBREC, PUBREL or PUBCOMP not supported
                ESP_LOGE("Decoder", "Unsupported message type: %x", decodedType);
                return UNSUPPORTED_MESSAGE_TYPE;
            }
            else if ((decodedType & 0xF0) == PUBLISH){
                // QoS 2 not supported
                return UNSUPPORTED_QOS;
            }
            else {
                // Just straight up wrong
                ESP_LOGE("Decoder", "Incorrect message type: %x", decodedType);
                return MALFORMED_MQTT_MESSAGE;
            }
    }
    msg->type = decodedType;

    // decode remaining length
    uint8_t* lengthBuffer = (uint8_t*)calloc(4, sizeof(uint8_t));
    memcpy(lengthBuffer, &messageBuffer[messageBufferIndex], 4);
    uint64_t decodedLength = 0;
    uint8_t decodedBytes = 0;
    uint16_t topicLength = 0;
    exitcode = decodeLength(&decodedLength, lengthBuffer, &decodedBytes);
    if (exitcode) {
        // malformed MQTT message
        return MALFORMED_MQTT_MESSAGE;
    }
    messageBufferIndex += decodedBytes;
    msg->length = decodedLength;

    // decode the rest of the message depending on type
    switch (msg->type)
    {
    case CONNECT:
        // check that protocol name is 'MQTT'
        uint8_t protocolNameLength = messageBuffer[messageBufferIndex++]*128;
        protocolNameLength += + messageBuffer[messageBufferIndex++];
        if (protocolNameLength != 4){
            // should be 4 for the string 'MQTT'
            return MALFORMED_MQTT_MESSAGE;
        }
        uint8_t* protocolNameBuf = (uint8_t*)malloc(protocolNameLength);
        memcpy(protocolNameBuf, &messageBuffer[messageBufferIndex], protocolNameLength);
        messageBufferIndex += protocolNameLength;
        if (strcmp((char*)protocolNameBuf, "MQTT") != 0){
            // malformed protocol name, yeet
            free(protocolNameBuf);
            return MALFORMED_MQTT_MESSAGE;
        }
        free(protocolNameBuf);

        // decode protocol version
        CONNECT(msg).protocolLevel = messageBuffer[messageBufferIndex++];

        // decode connect flags
        CONNECT(msg).connectFlags = messageBuffer[messageBufferIndex++];

        // import keepalive stats
        uint16_t keepalive = messageBuffer[messageBufferIndex++]*128;
        keepalive += messageBuffer[messageBufferIndex++];
        CONNECT(msg).keepAlive = keepalive;
    
        break;
    case CONNACK:
        // decode connection acknowledgement flagg
        CONNACK(msg).connackFlags = messageBuffer[messageBufferIndex++];

        // decode reason code
        CONNACK(msg).reasonCode = messageBuffer[messageBufferIndex++];
        
        break;
    case PUBLISH:
        // decode topic
        topicLength = messageBuffer[messageBufferIndex++]*128;
        topicLength += messageBuffer[messageBufferIndex++];
        memcpy(PUBLISH(msg).topic, &messageBuffer[messageBufferIndex], topicLength);
        messageBufferIndex += topicLength;

        // decode packet ID
        PUBLISH(msg).packetId = messageBuffer[messageBufferIndex++]*128;
        PUBLISH(msg).packetId += messageBuffer[messageBufferIndex++];

        // remove property length, unused here
        messageBufferIndex++;

        // decode data
        memcpy(PUBLISH(msg).payload, &messageBuffer[messageBufferIndex], (decodedLength + decodedBytes + 1 - messageBufferIndex));
        PUBLISH(msg).payloadSize = (decodedLength + decodedBytes + 1 - messageBufferIndex);
        messageBufferIndex += (decodedLength + decodedBytes + 1 - messageBufferIndex);

        break;
    case PUBACK:        
        // decode packet id
        PUBACK(msg).packetId = messageBuffer[messageBufferIndex++]*128;
        PUBACK(msg).packetId += messageBuffer[messageBufferIndex++];

        // decode reason code
        PUBACK(msg).reasonCode = messageBuffer[messageBufferIndex++];

        break;
    case SUBSCRIBE:
        // decode packet ID
        SUBSCRIBE(msg).packetId = messageBuffer[messageBufferIndex++]*128;
        SUBSCRIBE(msg).packetId += messageBuffer[messageBufferIndex++];

        // skip property length byte (0x00)
        messageBufferIndex++;

        // decode topic
        topicLength = messageBuffer[messageBufferIndex++]*128;
        topicLength += messageBuffer[messageBufferIndex++];
        memcpy(SUBSCRIBE(msg).topic, &messageBuffer[messageBufferIndex], topicLength);
        messageBufferIndex += topicLength;

        // ignore topic flags
        messageBufferIndex++;

        break;
    case SUBACK:
        // decode packet ID
        SUBACK(msg).packetId = messageBuffer[messageBufferIndex++]*128;
        SUBACK(msg).packetId += messageBuffer[messageBufferIndex++];

        // decode reason code
        SUBACK(msg).reasonCode = messageBuffer[messageBufferIndex++];

        break;
    case UNSUBSCRIBE:
        // decode packet ID
        UNSUBSCRIBE(msg).packetId = messageBuffer[messageBufferIndex++]*128;
        UNSUBSCRIBE(msg).packetId += messageBuffer[messageBufferIndex++];

        // skip property length byte (0x00)
        messageBufferIndex++;

        // decode topic
        uint16_t topicLength = messageBuffer[messageBufferIndex++]*128;
        topicLength += messageBuffer[messageBufferIndex++];
        memcpy(UNSUBSCRIBE(msg).topic, &messageBuffer[messageBufferIndex], topicLength);
        messageBufferIndex += topicLength;

        break;
    case UNSUBACK:
        // decode packet ID
        UNSUBACK(msg).packetId = messageBuffer[messageBufferIndex++]*128;
        UNSUBACK(msg).packetId += messageBuffer[messageBufferIndex++];

        // decode reason code
        UNSUBACK(msg).reasonCode = messageBuffer[messageBufferIndex++];

        break;
    case PINGREQ:
        // nothing else to decode
        break;
    case PINGRESP:
        // nothing else to decode
        break;
    case DISCONNECT:
        // decode reason code
        DISCONNECT(msg).reasonCode = messageBuffer[messageBufferIndex++];

        break;
    case AUTH:
        // decode reason code
        AUTH(msg).reasonCode = messageBuffer[messageBufferIndex++];

        break;
    default:
        // unsupported message type
        return UNSUPPORTED_MESSAGE_TYPE;
    }

    return OK;
}

/* calculate the remaining length of an MQTT message and store into 'length'*/
int calculateRemainingLength(MQTTMsg* msg, uint64_t* length){
    switch (msg->type)
    {
    case CONNECT:
        // static length
        *length = 10;
        break;
    case CONNACK:
        // static length
        *length = 2;
        break;
    case PUBLISH:
        // topic size, topic, packet id, property length, payload
        *length = 2 + strlen(PUBLISH(msg).topic) + 2 + 1 + PUBLISH(msg).payloadSize;
        break;
    case PUBACK:
        // static length
        *length = 3;
        break;
    case SUBSCRIBE:
        // packet id, property length, topic size, topic, topic flags
        *length = 3 + 2 + strlen(SUBSCRIBE(msg).topic) + 1;
        break;
    case SUBACK:
        // static length
        *length = 3;
        break;
    case UNSUBSCRIBE:
        // packet id, property length, topic size, topic
        *length = 3 + 2 + strlen(UNSUBSCRIBE(msg).topic);
        break;
    case UNSUBACK:
        // static length
        *length = 3;
        break;
    case PINGREQ:
        *length = 0;
        break;
    case PINGRESP:
        *length = 0;
        break;
    case DISCONNECT:
        // static length
        *length = 1;
        break;
    case AUTH:
        // static length
        *length = 1;
        break;
    default:
        // unsupported message type probably, or someone forgot to set message type
        return UNSUPPORTED_MESSAGE_TYPE;
    }
    return OK;
}

uint8_t validateACK(MQTTMsg* msg){
    switch (msg->type)
    {
    case CONNECT:
        // does not have reason code
        return MISC_ERROR;
    case CONNACK:
        return CONNACK(msg).reasonCode;
    case PUBLISH:
        // does not have reason code
        return MISC_ERROR;
    case PUBACK:
        return PUBACK(msg).reasonCode;
    case SUBSCRIBE:
        // does not have reason code
        return MISC_ERROR;
    case SUBACK:
        return SUBACK(msg).reasonCode;
    case UNSUBSCRIBE:
        // does not have reason code
        return MISC_ERROR;
    case UNSUBACK:
        return UNSUBACK(msg).reasonCode;
    case PINGREQ:
        // does not have reason code
        return MISC_ERROR;
    case PINGRESP:
        // does not have reason code
        return MISC_ERROR;
    case DISCONNECT:
        return DISCONNECT(msg).reasonCode;
    case AUTH:
        return AUTH(msg).reasonCode;
    default:
        // unsupported message type probably, or someone forgot to set message type
        return UNSUPPORTED_MESSAGE_TYPE;
    }
}