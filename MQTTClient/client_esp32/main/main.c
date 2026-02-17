#include "freertos/FreeRTOS.h"
#include "station.h"
#include "MQTTClient.h"
#include "esp_random.h"

#define BROKER_SOCKET_NUM CONFIG_MQTT_BROKER_SOCKET
#define BROKER_IP_ADDR CONFIG_MQTT_BROKER_IP

void exampleCallback(void* data, uint64_t dataSize){
    char dataAsText[dataSize+1];
    memcpy(dataAsText, data, dataSize);
    for (int i=0; i<dataSize; i++) dataAsText[i]=dataAsText[i]+'0';
    dataAsText[dataSize] = '\0';
    ESP_LOGI("Callback", "Data Recieved!: %s", dataAsText);
}


void generatorTask(void *args){ 
    uint32_t randval;
    char* logTag = pcTaskGetName(xTaskGetCurrentTaskHandle());
    ESP_LOGI(logTag, "Generator task created");
    while (1){
        randval = esp_random();
        ESP_LOGI(logTag, "New value set: %d", randval);
        memcpy(((PublisherArgs*)args)->data, &randval, sizeof(uint32_t));
        vTaskDelay(pdMS_TO_TICKS(1000));
    }
    vTaskDelete( NULL );
}

SemaphoreHandle_t rngMutex;
SemaphoreHandle_t rngPause;

void app_main(void)
{
    int exitcode;
    rngMutex = xSemaphoreCreateMutex();
    rngPause = xSemaphoreCreateMutex();

    PublisherArgs* pubArgs = malloc(sizeof(PublisherArgs));
    pubArgs->parentHandle = xTaskGetCurrentTaskHandle();
    pubArgs->topic = "RNG";
    pubArgs->mutex = rngMutex;
    pubArgs->pause = rngPause;
    pubArgs->dataSize = sizeof(uint32_t);
    pubArgs->data = calloc(1, pubArgs->dataSize);
    pubArgs->delay = 500;

    SubscriberArgs* subArgs = malloc(sizeof(SubscriberArgs));
    subArgs->parentHandle = xTaskGetCurrentTaskHandle();
    subArgs->topic = "rngval";
    subArgs->mutex = rngMutex;
    subArgs->pause = rngPause;
    subArgs->callback = &exampleCallback;
    subArgs->delay = 500;

    // Imma be frank, the WIFI part is straight copied from the ESP example project "station", mayhaps that will change at some point but I would rather finish the project on time

    //Initialize NVS
    esp_err_t ret = nvs_flash_init();
    if (ret == ESP_ERR_NVS_NO_FREE_PAGES || ret == ESP_ERR_NVS_NEW_VERSION_FOUND) {
      ESP_ERROR_CHECK(nvs_flash_erase());
      ret = nvs_flash_init();
    }
    ESP_ERROR_CHECK(ret);

    if (CONFIG_LOG_MAXIMUM_LEVEL > CONFIG_LOG_DEFAULT_LEVEL) {
        /* If you only want to open more logs in the wifi module, you need to make the max level greater than the default level,
         * and call esp_log_level_set() before esp_wifi_init() to improve the log level of the wifi module. */
        esp_log_level_set("wifi", CONFIG_LOG_MAXIMUM_LEVEL);
    }

    //Try to connect to the AP
    ESP_LOGI(TAG, "ESP_WIFI_MODE_STA");
    exitcode = wifi_init_sta();
    if (exitcode) {
        ESP_LOGE(TAG, "Station init exited with code %d\n", exitcode);
    }

    //Initializing client
    ESP_LOGI("MQTTClient", "Running init_client()...");
    init_client();

    //Connect to server socket
    ESP_LOGI("MQTTClient", "Trying to initialize socket");
    int brokerSocket = socket(AF_INET, SOCK_STREAM, IPPROTO_TCP);
    while (brokerSocket < 0) {
            ESP_LOGE(TAG, "Failed to create socket: errno %d\n", errno);
            vTaskDelay(pdMS_TO_TICKS(5000));
            vTaskDelete(NULL);
    }
    struct sockaddr_in dest_addr = {
        .sin_family = AF_INET,
        .sin_port = htons(BROKER_SOCKET_NUM)
    };
    inet_pton(AF_INET, BROKER_IP_ADDR, &dest_addr.sin_addr);
    ESP_LOGI("MQTTClient", "Trying to connect to broker on IP: %s:%d", CONFIG_MQTT_BROKER_IP, CONFIG_MQTT_BROKER_SOCKET);
    exitcode = connect(brokerSocket, (struct sockaddr *)&dest_addr, sizeof(dest_addr));
    while (exitcode != 0) {
        if (errno == 128){ // host unreachable
            ESP_LOGE(TAG, "Endpoint does not exist, restart required");
            esp_restart();
        }
        ESP_LOGE(TAG, "Socket connect failed, retrying in 5s: errno %d", errno);
        vTaskDelay(pdMS_TO_TICKS(5000));
        exitcode = connect(brokerSocket, (struct sockaddr *)&dest_addr, sizeof(dest_addr));
    }

    // pubArgs->socketHandle = (intptr_t)brokerSocket;
    subArgs->socketHandle = (intptr_t)brokerSocket;

    //Spawn Publisher task
    // ESP_LOGI("MQTTClient", "Spawning publisher task");
    // xTaskCreate(createPublisher, "rngPublisher", 4096, (void*)pubArgs, 4, NULL);

    //Spawn Generator task bcuz I literally don't have a single sensor I could connect to the ESP to generate data
    // ESP_LOGI("MQTTClient", "Spawning generator task");
    // xTaskCreate(generatorTask, "rngTask", 2048, (void*)pubArgs, 5, NULL);

    //Spawn Subscriber Task
    ESP_LOGI("MQTTClient", "Spawning subscriber task");
    xTaskCreate(createSubscriber, "rngSubscriber", 4096, (void*)subArgs, 4, NULL);

    uint32_t publisher_exitcode;
    xTaskNotifyWait(0, 0, &publisher_exitcode, portMAX_DELAY);
    ESP_LOGI("MQTTClient", "publisher '%s' exited with %d", "rngPublisher", publisher_exitcode);

    ESP_LOGI("MQTTClient", "Closing socket");
    closesocket(pubArgs->socketHandle);
    free(pubArgs);
    free(subArgs);
}