#ifndef MQTTCLIENT_H
#define MQTTCLIENT_H
#include "MQTTMsg.h"
#include "MQTTConfig.h"
#include <stdint.h>
#include "freertos/FreeRTOS.h"
#include "freertos/semphr.h"
#include "freertos/task.h"
#include "esp_log.h"
#include "lwip/sockets.h"
#include "lwip/netdb.h"
#include <string.h>

// packet ID storage
extern uint32_t PacketIDsInUse[MAX_UNIQUE_PACKET_IDS];

/* @brief initialize objects required for client to function
 * @return int - init exitcode
 */
int init_client();

// data passing structures


 /* @brief struct for passing arguments to subscriber threads
  * @param parentHandle parent task handle for leaving exitcodes
  * @param topic the topic that the subscriber will listen on
  * @param callback a function that will be called with the PUBLISH payload as argument after each recieved PUBLISH packet
  * @param socket a ready and open socket handle connected to the broker
  * @param mutex a semaphore synchronization primitive of the user's choice
  * @param pause another semaphore. Lock to safely pause subscriber callback execution
  * @param delay how long (in milliseconds) should the task wait between scans, -1 for no wait
  */
typedef struct SubscriberArgs {
    TaskHandle_t parentHandle;
    char* topic;
    void* (*callback)(uint8_t* bytes, uint64_t bufsize);
    intptr_t socketHandle;
    SemaphoreHandle_t mutex;
    SemaphoreHandle_t pause;
    time_t delay;
} SubscriberArgs;


 /* @brief struct for passing arguments to publisher threads
  * @param parentHandle parent task handle for leaving exitcodes
  * @param topic the topic that the publisher will publish on
  * @param data a container for passing data to publisher thread
  * @param dataSize size of whatever is sitting under data
  * @param socket a ready and open socket handle connected to the broker
  * @param mutex a semaphore synchronization primitive of the user's choice
  * @param pause another semaphore. Lock to safely pause publisher loop execution
  * @param delay how long (in milliseconds) should the task wait between scans, -1 for no wait
  */
typedef struct PublisherArgs {
    TaskHandle_t parentHandle;
    char* topic;
    void* data;
    uint64_t dataSize;
    intptr_t socketHandle;
    SemaphoreHandle_t mutex;
    SemaphoreHandle_t pause;
    time_t delay;
} PublisherArgs;


// forward function definitions:


/** @brief Creates a subscriber that will try to subscribe to 'topic' and call 'callback' with the payload as argument on every PUBLISH recieved.
  *
  * The subscriber is maintains thread-safety via the supplied semaphore
  * The argument will be passed in the form of raw byte data, the callback needs to handle unpacking the data.
  * To run the subscriber you need to run this function as a thread using your preferred threading library.
  * 
  * NOTICE: the SubscriberArgs struct passed to the subscriber thread is expected to exist for the entire lifetime of the thread, otherwise it might cause unexpected behaviour
  * @param args a struct containing all arguments necessary for the subscriber to function
  * @return void* - standard for thread functions
  */
void createSubscriber(void* args);


/** @brief creates a publisher.
  * 
  * The publisher will run a loop:
  * 
  * - wait on 'semaphore' (call 'P' on 'semaphore', for compatibility the publisher must know what function to call to block)
  * 
  * - try to pull data from 'source'
  * 
  * - publish to broker on 'topic'
  * 
  * - release 'semaphore' via 'V'
  *
  * NOTICE: the PublisherArgs struct passed to the publisher thread is expected to exist for the entire lifetime of the thread, otherwise it might cause unexpected behaviour
  * @param args a struct containing all arguments necessary for the publisher to function
  * @return void* - standard for thread functions
  * 
  */
void createPublisher(void* args);


#endif