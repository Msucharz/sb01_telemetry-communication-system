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
    uint8_t bytebuf[MAX_ENCODED_MQTTMSG_SIZE];
    uint64_t outputLength = 0;
    uint16_t currPacketID = 0;
    int exitcode = 0;
    SubscriberArgs* subargs = (SubscriberArgs*)args;
    char* logTag = pcTaskGetName(xTaskGetCurrentTaskHandle());

    // create CONNECT msg
    msg->type = CONNECT;
    CONNECT(msg).protocolLevel=0x05;
    CONNECT(msg).connectFlags=0x02;
    CONNECT(msg).keepAlive=0x0000;
    calculateRemainingLength(msg, &outputLength);
    msg->length = outputLength;

    // send CONNECT msg
    ESP_LOGI(logTag, "Constructing CONNECT message");
    exitcode = encodeMQTTMsg(msg, bytebuf, MAX_ENCODED_MQTTMSG_SIZE, &outputLength);
    if (exitcode) {
        ESP_LOGE(logTag, "Could not construct CONNECT message: exitcode %d", exitcode);
        xTaskNotify(subargs->parentHandle, exitcode, eSetValueWithOverwrite);
        vTaskDelete(NULL);
    }
    ESP_LOGI(logTag, "Sending CONNECT message");
    send(subargs->socketHandle, bytebuf, outputLength, 0);

    // try to recieve CONNACK
    ESP_LOGI(logTag, "Trying to recieve CONNACK");
    exitcode = recv(subargs->socketHandle, bytebuf, sizeof(MQTTMsg), 0);
    while (exitcode <= 0) {
        ESP_LOGW(logTag, "CONNACK not recieved, retrying...");
        exitcode = recv(subargs->socketHandle, bytebuf, sizeof(MQTTMsg), 0);
        vTaskDelay(1000);
    }

    ESP_LOGI(logTag, "Recieved message, decoding");
    exitcode = decodeMQTTMsg(bytebuf, outputLength, msg);
    if (exitcode) {
        ESP_LOGE(logTag, "Could not decode CONNACK: exitcode %d", exitcode);
        xTaskNotify(subargs->parentHandle, exitcode, eSetValueWithOverwrite);
        vTaskDelete(NULL);
    }
    if (validateACK(msg)) {
        ESP_LOGW(logTag, "CONNACK decoded, nonzero reason code: %d", exitcode);
        xTaskNotify(subargs->parentHandle, MISC_ERROR, eSetValueWithOverwrite);
        vTaskDelete(NULL);
    } // maybe when nonzero reason codes are implemented this will do more than just die

    // create SUBSCRIBE msg
    ESP_LOGI(logTag, "Creating SUBSCRIBE message");
    msg->type = SUBSCRIBE;
    exitcode = getPacketID(&currPacketID);
    if (exitcode) {
        ESP_LOGE(logTag, "Could not register packet ID");
        xTaskNotify(subargs->parentHandle, exitcode, eSetValueWithOverwrite);
        vTaskDelete(NULL);
    }
    SUBSCRIBE(msg).packetId = currPacketID;
    strcpy(SUBSCRIBE(msg).topic, subargs->topic);
    calculateRemainingLength(msg, &outputLength);
    msg->length = outputLength;

    // send SUBSCRIBE msg
    ESP_LOGI(logTag, "Encoding SUBSCRIBE message");
    exitcode = encodeMQTTMsg(msg, bytebuf, MAX_ENCODED_MQTTMSG_SIZE, &outputLength);
    if (exitcode) {
        ESP_LOGW(logTag, "Could not encode SUBSCRIBE message: exitcode %d", exitcode);
        xTaskNotify(subargs->parentHandle, exitcode, eSetValueWithOverwrite);
        vTaskDelete(NULL);
    }
    ESP_LOGI(logTag, "Sending SUBSCRIBE message");
    send(subargs->socketHandle, bytebuf, outputLength, 0);

    // try to recieve SUBACK
    ESP_LOGI(logTag, "Trying to recieve SUBACK");
    exitcode = recv(subargs->socketHandle, bytebuf, sizeof(MQTTMsg), 0);
    while (exitcode <= 0) {
        ESP_LOGW(logTag, "SUBACK not recieved, retrying...");
        exitcode = recv(subargs->socketHandle, bytebuf, sizeof(MQTTMsg), 0);
        vTaskDelay(1000);
    }

    ESP_LOGI(logTag, "Recieved message, decoding");
    exitcode = decodeMQTTMsg(bytebuf, outputLength, msg);
    if (exitcode) {
        ESP_LOGE(logTag, "Could not decode SUBACK message: exitcode %d", exitcode);
        xTaskNotify(subargs->parentHandle, exitcode, eSetValueWithOverwrite);
        vTaskDelete(NULL);
    }
    if (validateACK(msg)) {
        ESP_LOGE(logTag, "SUBACK decoded, nonzero reason code: %d", exitcode);
        xTaskNotify(subargs->parentHandle, MISC_ERROR, eSetValueWithOverwrite);
        vTaskDelete(NULL);
    } // maybe when nonzero reason codes are implemented this will do more than just die
    releasePacketID(currPacketID);

    ESP_LOGI(logTag, "Entering subscriber loop");
    while (1){
        ESP_LOGI(logTag, "Free stack: %d", uxTaskGetStackHighWaterMark(NULL));
        // wait on pause
        xSemaphoreGive(subargs->pause);
        xSemaphoreTake(subargs->pause, portMAX_DELAY);
        // try to recieve pending changes
        ESP_LOGI(logTag, "Checking for PUBLISH");
        exitcode = recv(subargs->socketHandle, bytebuf, sizeof(MQTTMsg), 0);
        // continue if timeout
        if (exitcode == 0) {
            ESP_LOGI(logTag, "No new data pending");
            if (subargs->delay != -1) vTaskDelay(pdMS_TO_TICKS(subargs->delay));
            continue;
        }
        if (exitcode < 0) {
            ESP_LOGE(logTag, "Negative recv exitcode: problem with socket connection: exitcode %d", exitcode);
            xTaskNotify(subargs->parentHandle, exitcode, eSetValueWithOverwrite);
            vTaskDelete(NULL);
        }
        ESP_LOGI(logTag, "Message recieved, decoding");
        exitcode = decodeMQTTMsg(bytebuf, outputLength, msg);
        if (exitcode) {
            ESP_LOGE(logTag, "Could not decode message: exitcode %d", exitcode);
            xTaskNotify(subargs->parentHandle, exitcode, eSetValueWithOverwrite);
            vTaskDelete(NULL);
        }
        // callback with new data
        ESP_LOGI(logTag, "Running callback with new data");
        xSemaphoreTake(subargs->mutex, portMAX_DELAY);
        (*subargs->callback)(PUBLISH(msg).payload, PUBLISH(msg).payloadSize);
        xSemaphoreGive(subargs->mutex);
        // send out PUBACK
        ESP_LOGI(logTag, "Creating PUBACK message");
        currPacketID = PUBLISH(msg).packetId;
        msg->type = PUBACK;
        PUBACK(msg).packetId = currPacketID;
        PUBACK(msg).reasonCode = 0x00;
        calculateRemainingLength(msg, &outputLength);
        msg->length = outputLength;
        
        ESP_LOGI(logTag, "Encoding PUBACK message");
        exitcode = encodeMQTTMsg(msg, bytebuf, MAX_ENCODED_MQTTMSG_SIZE, &outputLength);
        if (exitcode){
            ESP_LOGE(logTag, "Could not encode PUBACK: exitcode %d", exitcode);
            xTaskNotify(subargs->parentHandle, exitcode, eSetValueWithOverwrite);
            vTaskDelete(NULL);
        }
        send(subargs->socketHandle, bytebuf, outputLength, 0);
        if (subargs->delay != -1) vTaskDelay(pdMS_TO_TICKS(subargs->delay));
    }

    xTaskNotify(subargs->parentHandle, 0, eSetValueWithOverwrite);
    vTaskDelete( NULL );
}

void createPublisher(void* args){
    MQTTMsg m;
    MQTTMsg* msg = &m;
    uint8_t bytebuf[MAX_ENCODED_MQTTMSG_SIZE];
    uint16_t reservedPacketID;
    void* oldData;
    uint64_t outputLength = 0;
    uint64_t oldDataSize = 0;
    int exitcode = 0;
    PublisherArgs* pubargs = (PublisherArgs*)args;
    char* logTag = pcTaskGetName(xTaskGetCurrentTaskHandle());

    // create CONNECT msg
    msg->type = CONNECT;
    CONNECT(msg).protocolLevel=0x05;
    CONNECT(msg).connectFlags=0x02;
    CONNECT(msg).keepAlive=0x0000;
    calculateRemainingLength(msg, &outputLength);
    msg->length = outputLength;

    // send CONNECT msg
    ESP_LOGI(logTag, "Constructing CONNECT message");
    exitcode = encodeMQTTMsg(msg, bytebuf, MAX_ENCODED_MQTTMSG_SIZE, &outputLength);
    if (exitcode) {
        ESP_LOGE(logTag, "Could not construct CONNECT message: exitcode %d", exitcode);
        xTaskNotify(pubargs->parentHandle, exitcode, eSetValueWithOverwrite);
        vTaskDelete(NULL);
    }
    ESP_LOGI(logTag, "Sending CONNECT message");
    send(pubargs->socketHandle, bytebuf, outputLength, 0);

    // try to recieve CONNACK
    ESP_LOGI(logTag, "Trying to recieve CONNACK");
    exitcode = recv(pubargs->socketHandle, bytebuf, sizeof(MQTTMsg), 0);
    while (exitcode <= 0) {
        ESP_LOGW(logTag, "CONNACK not recieved, retrying...");
        exitcode = recv(pubargs->socketHandle, bytebuf, sizeof(MQTTMsg), 0);
        vTaskDelay(1000);
    }
    ESP_LOGI(logTag, "Recieved message, decoding");
    exitcode = decodeMQTTMsg(bytebuf, outputLength, msg);
    if (exitcode) {
        ESP_LOGE(logTag, "Could not decode CONNACK message: exitcode %d", exitcode);
        xTaskNotify(pubargs->parentHandle, exitcode, eSetValueWithOverwrite);
        vTaskDelete(NULL);
    }
    if (exitcode = validateACK(msg), exitcode) {
        ESP_LOGW(logTag, "CONNACK decoded, nonzero reason code: %d", exitcode);
        xTaskNotify(pubargs->parentHandle, MISC_ERROR, eSetValueWithOverwrite);
        vTaskDelete(NULL);
    } // maybe when nonzero reason codes are implemented this will do more than just die

    // main publisher loop
    oldData = malloc(MAX_PAYLOAD_SIZE);
    ESP_LOGI(logTag, "Entering publisher loop");
    while (1){
        ESP_LOGI(logTag, "Free stack: %d", uxTaskGetStackHighWaterMark(NULL));
        // wait on pause
        xSemaphoreGive(pubargs->pause);
        xSemaphoreTake(pubargs->pause, portMAX_DELAY);
        // check for new data
        xSemaphoreTake(pubargs->mutex, portMAX_DELAY);
        if (pubargs->dataSize > MAX_PAYLOAD_SIZE) {
            ESP_LOGE(logTag, "Data size bigger than max payload size, cannot create MQTT message");
            free(oldData);
            xSemaphoreGive(pubargs->mutex);
            xTaskNotify(pubargs->parentHandle, MISC_ERROR, eSetValueWithOverwrite);
            vTaskDelete(NULL);
        }
        if (pubargs->data == NULL) {
            ESP_LOGE(logTag, "data pointer is nullptr, panicking");
            free(oldData);
            xTaskNotify(pubargs->parentHandle, MISC_ERROR, eSetValueWithOverwrite);
            vTaskDelete(NULL);
        }
        if (oldDataSize != pubargs->dataSize || memcmp(oldData, pubargs->data, MAX_PAYLOAD_SIZE) != 0){
            ESP_LOGI(logTag, "Data has been modified, creating PUBLISH message");
            memcpy(oldData, pubargs->data, pubargs->dataSize);
            oldDataSize = pubargs->dataSize;
            // create PUBLISH msg
            msg->type = PUBLISH;
            exitcode = getPacketID(&reservedPacketID);
            PUBLISH(msg).packetId = reservedPacketID;
            if (exitcode) {
                ESP_LOGE(logTag, "Could not recieve packet ID");
                xTaskNotify(pubargs->parentHandle, exitcode, eSetValueWithOverwrite);
                vTaskDelete(NULL);
            }
            strcpy(PUBLISH(msg).topic, pubargs->topic);
            memcpy(PUBLISH(msg).payload, pubargs->data, pubargs->dataSize);
            PUBLISH(msg).payloadSize = pubargs->dataSize;
            calculateRemainingLength(msg, &outputLength);
            msg->length = outputLength;
            // encode message
            ESP_LOGI(logTag, "Encoding PUBLISH message");
            exitcode = encodeMQTTMsg(msg, bytebuf, MAX_ENCODED_MQTTMSG_SIZE, &outputLength);
            if (exitcode){
                ESP_LOGE(logTag, "Error when encoding PUBLISH message: exitcode %d", exitcode);
                free(oldData);
                xSemaphoreGive(pubargs->mutex);
                xTaskNotify(pubargs->parentHandle, exitcode, eSetValueWithOverwrite);
                vTaskDelete(NULL);
            }
            ESP_LOGI(logTag, "Sending PUBLISH message");
            send(pubargs->socketHandle, bytebuf, outputLength, 0);
            // try to recieve PUBACK msg
            ESP_LOGI(logTag, "Waiting for PUBACK");
            exitcode = recv(pubargs->socketHandle, bytebuf, sizeof(MQTTMsg), 0);
            while (exitcode <= 0) {
                ESP_LOGW(logTag, "PUBACK not recieved, retrying...");
                exitcode = recv(pubargs->socketHandle, bytebuf, sizeof(MQTTMsg), 0);
                vTaskDelay(1000);
            }
            ESP_LOGI(logTag, "Decoding recieved message");
            exitcode = decodeMQTTMsg(bytebuf, outputLength, msg);
            if (exitcode) {
                ESP_LOGE(logTag, "Could not decode PUBACK: exitcode %d", exitcode);
                free(oldData);
                xSemaphoreGive(pubargs->mutex);
                xTaskNotify(pubargs->parentHandle, exitcode, eSetValueWithOverwrite);
                vTaskDelete(NULL);
            }
            if (exitcode = validateACK(msg), exitcode) {
                ESP_LOGW(logTag, "PUBACK recieved, nonzero reason code: %d", exitcode);
                free(oldData);
                xSemaphoreGive(pubargs->mutex);
                xTaskNotify(pubargs->parentHandle, exitcode, eSetValueWithOverwrite); // maybe when nonzero reason codes are implemented this will do more than just die
                vTaskDelete(NULL);
            }
            releasePacketID(reservedPacketID);
        }
        xSemaphoreGive(pubargs->mutex);
        if (pubargs->delay != -1) vTaskDelay(pdMS_TO_TICKS(pubargs->delay));
    }
    vTaskDelete( NULL );
}