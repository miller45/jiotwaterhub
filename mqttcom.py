# -*- coding: utf-8 -*-
import paho.mqtt.client as mqtt
import posixpath as path
import syslog
import json

import re



def replace_all(text, dic):
    for i in dic:
        text = text.replace(i, dic[i])
    return text

def debugout(msg):
    #pass
    print(msg)


def slog(msg):
    syslog.syslog(msg)
    debugout(msg)


class MQTTComm:
    def __init__(self, server_address, version, auto_connect=True):
        self.sensState = {}
        self.lastContact = {}
        self.lastTimeStamps = {}
        self.lastValues = {}
        self.timeMS = 0
        self.connected = False
        self.online_count = 0
        self.last_main_exception = None  # if main thread (main.py) caught an exception
        self.last_main_exception_localtime = None
        self.water_output_topic = None
        self.waterhub = None
        self.watersensor_topics = None
        self.version = version
        self.server_address = server_address
        self.client = mqtt.Client()
        if auto_connect:
            self.connect()

    def __del__(self):
        if not self.client is None and self.client.is_connected():
            self.client.disconnect()


    def configure_waterstats(self,output_topic, waterpulse_topic, water_liter_topic):
        self.water_output_topic = output_topic
        self.watersensor_topics = [waterpulse_topic, water_liter_topic]
        self.waterhub = waterpulse_topic.split("/")[-2]
        debugout(self.waterhub)

    def connect(self):
        self.client.on_connect = self.on_connect
        self.client.on_message = self.on_message
        self.client.on_disconnect = self.on_disconnect

        self.client.connect(self.server_address, 1883, 60)

        if not self.watersensor_topics is None:
            for ftp in self.watersensor_topics:
                debugout('subscribing to {}'.format(ftp))
                self.client.subscribe(ftp)


    def on_connect(self, client, userdata, flags, rc):
        slog("connected to mqtt")
        # Re-subscribe every time we (re)connect so topics are restored after
        # a broker restart or network outage.
        if self.watersensor_topics is not None:
            for topic in self.watersensor_topics:
                debugout(f"(re)subscribing to {topic}")
                self.client.subscribe(topic)

    def on_disconnect(self, client, userdata, flags):
        slog("disconnected from mqtt")
        pass

    def on_message(self, client, userdata, msg):
        parts = msg.topic.split("/")
        item = parts[-1]
        hub = parts[-2]
        # print(msg.topic)
        if item == 'LWT':
            payload = msg.payload.decode('utf-8')
            if payload == "Online":
                self.online_count += 1
            elif payload == "Offline":
                self.online_count -= 1
            debugout(f"got LWT message: {payload}")

        if hub ==  self.waterhub and item == 'SENSOR':
            payload = msg.payload.decode('utf-8')
            if len(payload) > 2:
                data = json.loads(payload)
                if "COUNTER" in data:
                    for key in data['COUNTER']:
                        debugout(f"{key}: {data['COUNTER'][key]}")
        if hub == self.waterhub and item == 'WATERLITER':
            nowts = msg.timestamp
            prevts = None
            if "WATERLITER" in self.lastTimeStamps:
                prevts=self.lastTimeStamps["WATERLITER"]
            self.lastTimeStamps["WATERLITER"] = nowts

            payload = msg.payload.decode('utf-8')
            wl = payload
            prevwl=None
            wfl=0.0
            if re.search("^[0-9.]+$", wl):
                wfl = float(wl)
                if  "WATERLITER" in self.lastValues:
                    prevwl = self.lastValues["WATERLITER" ]
                debugout(f"WATER LITER {wfl}")
                self.lastValues["WATERLITER"]=wfl

            tsdelta=0
            if not prevts is None and not prevwl is None:
                tsdelta = float(nowts-prevts)
                debugout(f"TS delta {tsdelta}")
                wldelta = wfl - prevwl
                retopic = path.join(self.water_output_topic, "WATERSPEED1")
                if tsdelta>0 and wldelta>0:
                    # tsdelta is seconds
                    wspeed=round(wldelta/tsdelta*60,3)
                   # debugout(f"wspeed {wspeed}")
                    self.client.publish(retopic, f"{wspeed}")
                else:
                    nv=0.0
                    self.client.publish(retopic, f"{nv}")

    def slog(self, msg):
        syslog.syslog(msg)
        print(msg)

    def loop_forever(self):
        self.client.loop_forever()
