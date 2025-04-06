# -*- coding: utf-8 -*-
import configparser
import mqttcom
import syslog
import time
import datetime
import os.path


print("Starting MQTT water Hub")

hpConfig = configparser.ConfigParser()

if os.path.exists("config.local.ini"):
    hpConfig.read("config.local.ini")
else:
    hpConfig.read("config.ini")



def slog(msg):
    syslog.syslog(msg)
    print(msg)


VERSION = "1.0.0"
slog(f"starting jiowaterhub {VERSION}")
mqttClient = mqttcom.MQTTComm(hpConfig["mqtt"]["server_address"], VERSION,auto_connect=False)
mqttClient.configure_waterstats(hpConfig["watermqtt"]["output_topic"],hpConfig["watermqtt"]["waterpulse_topic"],hpConfig["watermqtt"]["waterliter_topic"])
onon = True
mode = 0 # do not touch:needs only be changed once for device setup e.g. whole homeassistant erased


main_exception_counter=0
last_main_exception_counter=0

mqttClient.connect()

while onon:
    try:
        mqttClient.loop_forever()

    except BaseException as error:
        slog('An exception occurred during onon')  #: {}'.format(error))
        slog('{}: {}'.format(type(error).__name__, error))
        mqttClient.last_main_exception_localtime=datetime.datetime.now().isoformat()
        mqttClient.last_main_exception = '{}: {}'.format(type(error).__name__, error)
        main_exception_counter+=1
        if type(error) == KeyboardInterrupt:
            exit(0)
        slog("restarting after 5 secs")
        time.sleep(5)

slog("exited jiowaterhub")