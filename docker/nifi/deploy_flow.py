"""Crée (ou recrée) dans NiFi les deux flux d'ingestion vers Kafka, par l'API REST. Rejouable sans risque.

1. « AIS - Rejeu historique » : ListFile -> FetchFile -> SplitText -> ControlRate -> PublishKafkaRecord
   lit landing/rejeu/*.ndjson (produit par streaming/make_replay.py), sans clé ni internet.
2. « AIS - Temps reel aisstream.io » : ConnectWebSocket -> abonnement (PutWebSocket) ; messages reçus ->
   JoltTransformJSON -> PublishKafkaRecord. Démarré seulement si AISSTREAM_API_KEY est renseignée.

Les deux publient dans le topic `ais.raw`, clé = MMSI, au même format JSON (schéma bronze).
"""
import json
import os
import sys
import time

import requests
import urllib3

urllib3.disable_warnings()  # NiFi génère un certificat auto-signé à son premier démarrage
BASE = os.environ.get("NIFI_URL", "https://nifi:8443") + "/nifi-api"
KAFKA = os.environ.get("KAFKA_BOOTSTRAP", "kafka:29092")
WS_URI = os.environ.get("AISSTREAM_URL", "wss://stream.aisstream.io/v0/stream")
KEY = os.environ.get("AISSTREAM_API_KEY", "")
RATE = os.environ.get("AIS_REPLAY_RATE", "250")  # messages par seconde
S = requests.Session()
S.verify = False
S.trust_env = False
P = "org.apache.nifi.processors."


def call(method, path, body=None):
    r = S.request(method, BASE + path, json=body, timeout=60)
    if r.status_code >= 400:
        raise RuntimeError(f"NiFi {method} {path} : {r.status_code} {r.text[:500]}")
    return r.json() if r.text and "json" in r.headers.get("content-type", "") else r.text


def login():
    data = {"username": "admin", "password": os.environ["NIFI_PASSWORD"]}
    for _ in range(90):  # NiFi met 1 à 3 minutes à démarrer
        try:
            r = S.post(BASE + "/access/token", data=data, timeout=10)
            if r.status_code == 201:
                S.headers["Authorization"] = "Bearer " + r.text
                call("GET", "/flow/about")
                return
            if r.status_code == 400:
                sys.exit("NiFi refuse le mot de passe NIFI_PASSWORD du fichier .env")
        except (requests.RequestException, RuntimeError):
            pass
        time.sleep(3)
    sys.exit("NiFi ne répond pas après 5 minutes : voir « docker compose logs nifi »")


class Group:
    """Petit constructeur de flux : un groupe de processus, ses services, ses processeurs, ses liaisons."""

    def __init__(self, name, x):
        self.root = call("GET", "/flow/process-groups/root")["processGroupFlow"]["id"]
        self.delete(name)
        self.id = call("POST", f"/process-groups/{self.root}/process-groups",
                       {"revision": {"version": 0}, "component": {"name": name, "position": {"x": x, "y": 0}}})["id"]
        self.y, self.services = 0, []
        self.types = {t["type"]: t["bundle"] for t in call("GET", "/flow/processor-types")["processorTypes"]}
        self.stypes = {t["type"]: t["bundle"] for t in
                       call("GET", "/flow/controller-service-types")["controllerServiceTypes"]}

    def delete(self, name):
        for g in call("GET", f"/process-groups/{self.root}/process-groups")["processGroups"]:
            if g["component"]["name"] != name:
                continue
            gid = g["id"]
            call("PUT", f"/flow/process-groups/{gid}", {"id": gid, "state": "STOPPED"})
            call("PUT", f"/flow/process-groups/{gid}/controller-services", {"id": gid, "state": "DISABLED"})
            for _ in range(30):
                time.sleep(1)
                active = call("GET", f"/flow/process-groups/{gid}/status")["processGroupStatus"]["aggregateSnapshot"]
                services = call("GET", f"/flow/process-groups/{gid}/controller-services")["controllerServices"]
                if active["activeThreadCount"] == 0 and all(s["component"]["state"] == "DISABLED" for s in services):
                    break
            req = call("POST", f"/process-groups/{gid}/empty-all-connections-requests")["dropRequest"]["id"]
            for _ in range(30):
                if call("GET", f"/process-groups/{gid}/empty-all-connections-requests/{req}")["dropRequest"]["finished"]:
                    break
                time.sleep(1)
            v = call("GET", f"/process-groups/{gid}")["revision"]["version"]
            call("DELETE", f"/process-groups/{gid}?version={v}")

    def service(self, type_, name, props=None):
        r = call("POST", f"/process-groups/{self.id}/controller-services", {"revision": {"version": 0}, "component": {
            "type": type_, "bundle": self.stypes[type_], "name": name, "properties": props or {}}})
        self.services.append(r["id"])
        return r["id"]

    def proc(self, type_, name, props, auto=(), schedule="0 sec", x=0, y=None):
        if y is None:
            y, self.y = self.y, self.y + 180
        r = call("POST", f"/process-groups/{self.id}/processors", {"revision": {"version": 0}, "component": {
            "type": type_, "bundle": self.types[type_], "name": name, "position": {"x": x, "y": y},
            "config": {"properties": props, "autoTerminatedRelationships": list(auto), "schedulingPeriod": schedule}}})
        return r["id"]

    def link(self, src, dst, rels, fifo=False):
        end = lambda i: {"id": i, "groupId": self.id, "type": "PROCESSOR"}
        call("POST", f"/process-groups/{self.id}/connections", {"revision": {"version": 0}, "component": {
            "source": end(src), "destination": end(dst), "selectedRelationships": rels,
            "prioritizers": ["org.apache.nifi.prioritizer.FirstInFirstOutPrioritizer"] if fifo else []}})

    def kafka(self):
        """Lecteur/écrivain JSON et publication dans ais.raw (clé = MMSI), commune aux deux flux."""
        reader = self.service("org.apache.nifi.json.JsonTreeReader", "Lecteur JSON")
        writer = self.service("org.apache.nifi.json.JsonRecordSetWriter", "Ecrivain JSON")
        return self.proc(P + "kafka.pubsub.PublishKafkaRecord_2_6", "Publier dans Kafka ais.raw", {
            "bootstrap.servers": KAFKA, "topic": "ais.raw", "record-reader": reader, "record-writer": writer,
            "use-transactions": "false", "acks": "1", "message-key-field": "MMSI"}, auto=["success"])

    def start(self):
        for sid in self.services:
            v = call("GET", f"/controller-services/{sid}")["revision"]
            call("PUT", f"/controller-services/{sid}/run-status", {"revision": v, "state": "ENABLED"})
        for _ in range(30):
            states = {call("GET", f"/controller-services/{s}")["component"]["state"] for s in self.services}
            if states == {"ENABLED"}:
                break
            time.sleep(1)
        else:
            raise RuntimeError(f"services NiFi non activés : {states}")
        bad = [f"{p['component']['name']} : {p['component']['validationErrors']}" for p in
               call("GET", f"/process-groups/{self.id}/processors")["processors"]
               if p["component"].get("validationErrors")]
        if bad:
            raise RuntimeError("processeurs NiFi invalides : " + " | ".join(bad))
        call("PUT", f"/flow/process-groups/{self.id}", {"id": self.id, "state": "RUNNING"})


def replay_flow():
    g = Group("AIS - Rejeu historique", 400)
    ls = g.proc(P + "standard.ListFile", "Surveiller landing/rejeu", {
        "Input Directory": "/data/landing/rejeu", "File Filter": r".*\.ndjson", "Minimum File Age": "0 sec",
        "listing-strategy": "timestamps"}, schedule="3 sec")
    ft = g.proc(P + "standard.FetchFile", "Lire le fichier", {"Completion Strategy": "None"},
                auto=["not.found", "permission.denied", "failure"])
    sp = g.proc(P + "standard.SplitText", "Decouper en lots", {"Line Split Count": RATE, "Header Line Count": "0"},
                auto=["original", "failure"])
    ct = g.proc(P + "standard.ControlRate", f"Cadencer : {RATE} messages/s", {
        "Rate Control Criteria": "flowfile count", "Maximum Rate": "1", "Time Duration": "1 sec"}, auto=["failure"])
    pk = g.kafka()
    g.link(ls, ft, ["success"])
    g.link(ft, sp, ["success"])
    g.link(sp, ct, ["splits"], fifo=True)
    g.link(ct, pk, ["success"], fifo=True)
    g.link(pk, pk, ["failure"])
    g.start()
    print("[nifi] flux « Rejeu historique » démarré")


def live_flow():
    g = Group("AIS - Temps reel aisstream.io", 850)
    props = {"websocket-uri": WS_URI}
    if WS_URI.startswith("wss"):  # autorités de certification publiques fournies par Java
        # chemin de Java dans l'image apache/nifi:1.28.1
        java_home = os.environ.get("NIFI_JAVA_HOME", "/usr/lib/jvm/jre-11.0.25-bellsoft-x86_64")
        props["ssl-context-service"] = g.service("org.apache.nifi.ssl.StandardSSLContextService", "Certificats publics", {
            "Truststore Filename": f"{java_home}/lib/security/cacerts", "Truststore Type": "JKS",
            "Truststore Password": "changeit"})
    ws = g.service("org.apache.nifi.websocket.jetty.JettyWebSocketClient", "Client WebSocket aisstream", props)
    cn = g.proc(P + "websocket.ConnectWebSocket", "Connexion aisstream.io", {
        "websocket-client-controller-service": ws, "websocket-client-id": "ais"},
        auto=["disconnected", "failure"], schedule="10 sec")
    sub = {"APIKey": KEY or "CLE_A_RENSEIGNER", "BoundingBoxes": [[[33.0, -10.0], [36.5, -5.0]]],
           "FilterMessageTypes": ["PositionReport", "StandardClassBPositionReport"]}
    ab = g.proc(P + "standard.ReplaceText", "Message d'abonnement (cle + zone)", {
        "Replacement Strategy": "Always Replace", "Evaluation Mode": "Entire text",
        "Replacement Value": json.dumps(sub)}, auto=["failure"], x=500, y=0)
    pw = g.proc(P + "websocket.PutWebSocket", "Envoyer l'abonnement", {}, auto=["success", "failure"], x=500, y=180)
    spec = [{"operation": "shift", "spec": {
        "MetaData": {"MMSI": "MMSI", "time_utc": "TSTAMP", "ShipName": "NAME"},
        "Message": {"*": {"Latitude": "LATITUDE", "Longitude": "LONGITUDE", "Sog": "SOG", "Cog": "COG",
                          "TrueHeading": "HEADING", "NavigationalStatus": "NAVSTAT"}}}}]
    jt = g.proc("org.apache.nifi.processors.standard.JoltTransformJSON", "Aplatir vers le schema bronze", {
        "jolt-transform": "jolt-transform-chain", "jolt-spec": json.dumps(spec)}, auto=["failure"])
    pk = g.kafka()
    g.link(cn, ab, ["connected"])
    g.link(ab, pw, ["success"])
    g.link(cn, jt, ["text message", "binary message"])
    g.link(jt, pk, ["success"])
    g.link(pk, pk, ["failure"])
    if KEY:
        g.start()
        print("[nifi] flux « Temps réel aisstream.io » démarré")
    else:
        print("[nifi] flux « Temps réel aisstream.io » créé mais arrêté : AISSTREAM_API_KEY est vide dans .env")


if __name__ == "__main__":
    os.makedirs("/data/landing/rejeu", exist_ok=True)  # NiFi exige que le dossier surveillé existe
    login()
    replay_flow()
    live_flow()
