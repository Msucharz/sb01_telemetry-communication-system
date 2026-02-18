# sb01_telemetry-communication-system
---
## Introduction
This project was made as part of the recruitment process for the SKA research division (formerly balloon division). It is an implementation of a slightly simplified MQTT 5.0 broker + client, made to be easily expanded to cover the entire MQTT 5.0 standard. The goal of the project was a simple system allowing for the exchange of data between multiple payloads and onboard sensors during a mission.

The project is made of two parts:
- the server + MQTT broker combo
    - fully python, made with a central RaspberryPi host in mind
- the client
    - a FreeRTOS C version made for an ESP32 microcontroller, and a python version for anything else (including the broker host)

## Usage
### Prerequisites
- python 3
- esp-idf
    - consequently all of it's prerequisites
#### To run the broker:
- Open a hotspot from your machine of choice
- Modify config<pass>.py to suit your needs
- Run broker<pass>.py 
- The broker will (should) now run continuously on the machine

#### To run the client (ESP32):
'client_esp32' contains an example program making use of the actual MQTT component. To use the example, modify the project config with ```idf.py menuconfig```, build with ```idf.py build``` and flash.
To use the MQTT component itself in a project:
- modify the 'user adjustable constants' in MQTTConfig.h
- include MQTTClient<pass>.h in your project
- include the constants
- run init_client()
- to create a publisher:
    - create a socket and connect it to the broker
    - create a ```PublisherArgs``` struct
        - preferrably on the heap because it needs to exist for the entire existence of the publisher task
    - populate it with the necessary arguments
    - create a FreeRTOS task with ```createPublisher``` as the target, and the previously created ```PublisherArgs``` struct as args
    - every time the ```data``` field of ```PublisherArgs``` is modified, the publisher task will send the new data to the broker
    - you can optionally run ```xTaskNotifyWait``` to catch exitcodes from the publisher task if it dies (which can happen for many reasons, suprisingly according to MQTT 5.0 spec)
- to create a subscriber:
    - create a socket and connect it to the broker
    - create a ```SubscriberArgs``` struct
        - preferrably on the heap because it needs to exist for the entire existence of the publisher task
    - populate it with the necessary arguments
    - create a FreeRTOS task with ```createSubscriber``` as the target, and the previously created ```SubscriberArgs``` struct as args
    - the subscriber task will listen for data updates from the broker, then pass the recieved raw binary data as an argument to the callback function supplied in ```SubscriberArgs->callback```

#### To run the client (python)
As with the ESP32 client, 'client_python' contains an example implementation of an MQTT client using classes supplied in ```client.py```. To run the example, simply run ```python3 test_connection.py```
To create a custom client using these classes:
- to create a subscriber:
    - import the Subscriber class from ```client.py```
    - create a Subscriber instance with the appropriate arguments
    - run the ```listen()``` method of the Subscriber instance
- to create a publisher:
    - import the Publisher class from ```client.py```
    - create a Publisher instance with the appropriate arguments
    - when new data appears, run the ```update()``` method on the Publisher instance with the new data as the argument

## Additional Info
- The broker collects all traffic going through it and writes it into .csv files located in the folder specified in ```CONFIG['database']['path']``` in ```config.py```. Data is stored in separate files for each topic, as well as a raw communication dump written into the file specified under ```CONFIG['database']['raw_log_name']```
- The project is not fully compatible with the MQTT 5.0 standard due to time and resource limitations, but is made in a way as to be easy to modify into complying with the MQTT 5.0 standard. This does mean code overhead in some regards, but it is not big enough to worry about
- Unfortunately, the config files for the server+broker and the client are separate, make sure they are matching
- The broker handles ungraceful disconnects from clients, but due to the hardware limitations of the ESP32 microcontroller, the client cannot easily recover after a broker disconnect. A dirty fix could be added to simply restart the microcontroller when the publisher/subscriber task exits with a non-zero exitcode, but this is has problems so was ommitted