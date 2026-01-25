#ifndef MQTTCLIENT_H
#define MQTTCLIENT_H
#include "MQTTMsg.h"
#include <stdint.h>
// data passing structures


 /* @brief struct for passing arguments to subscriber threads
  * @param topic the topic that the subscriber will listen to
  * @param callback a function that will be called with the PUBLISH payload as argument after each recieved PUBLISH packet
  * @param mutex a semaphore synchronization primitive of the user's choice
  * @param pause another semaphore. Lock to safely pause subscriber callback execution
  * @param P a function that will be called on 'semaphore' to lock it
  * @param V a function that will be called on 'semaphore' to unlock it
  */
typedef struct SubscriberArgs {
    char* topic;
    void* (*callback)(uint8_t* bytes);
    void* mutex;
    void* pause;
    void* (*P)(void*);
    void* (*V)(void*);
} SubscriberArgs;


 /* @brief struct for passing arguments to publisher threads
  * @param topic the topic that the publisher will publish on
  * @param data a container for passing data to publisher thread
  * @param mutex a semaphore synchronization primitive of the user's choice
  * @param pause another semaphore. Lock to safely pause publisher loop execution
  * @param P a function that will be called on 'semaphore' to lock it
  * @param V a function that will be called on 'semaphore' to unlock it
  */
typedef struct PublisherArgs {
    char* topic;
    void* data;
    void* mutex;
    void* pause;
    void* (*P)(void*);
    void* (*V)(void*);
} PublisherArgs;


// forward function definitions:


/** @brief Creates a subscriber that will try to subscribe to 'topic' and call 'callback' with the payload as argument on every PUBLISH recieved.
  *
  * The subscriber is maintains thread-safety via the supplied semaphore
  * The argument will be passed in the form of raw byte data, the callback needs to handle unpacking the data.
  * To run the subscriber you need to run this function as a thread using your preferred threading library.
  * @param args a struct containing all arguments necessary for the subscriber to function
  * @return void* - standard for thread functions
  */
void* createSubscriber(SubscriberArgs* args);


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
  * NOTICE: This function runs a loop. to avoid blocking, this function should be called as a thread
  * @param args a struct containing all arguments necessary for the publisher to function
  * @return void* - standard for thread functions
  * 
  */
void* createPublisher(PublisherArgs* args);


#endif