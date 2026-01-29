#ifndef MQTT_CONFIG_H
#define MQTT_CONFIG_H
// Config file for MQTT client
// defines certain required system-specific functions and client constants
#define MAX_TOPIC_LENGTH 256
#define MAX_PAYLOAD_SIZE 256

typedef void* u_def_semaphore;
typedef void* (*P)(u_def_semaphore* sem);
typedef void* (*V)(u_def_semaphore* sem);

typedef void* u_def_socket;
typedef void* (*send)(uint8_t* bytes);
typedef void* (*recv)(uint8_t* bytes);


#endif