idf_component_register(SRCS "station.c"
                    REQUIRES esp_wifi nvs_flash MQTT
                    INCLUDE_DIRS "include")
