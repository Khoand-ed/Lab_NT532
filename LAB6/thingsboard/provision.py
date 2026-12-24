"""
LAB 6 - KHỞI TẠO THINGSBOARD: DEVICE CHO TỪNG PHÒNG, WIDGET VÀ DASHBOARD ĐIỂM DANH

Dùng lại ThingsBoard của Lab 4 (tenant "NT532.R12 - Nhom 10" phải có sẵn; chưa có thì chạy
LAB4/server rồi LAB4/thingsboard/provision.py trước). Script chỉ thêm phần của Lab 6, không đổi
device, dashboard hay trang Home của Lab 4. Chạy lại nhiều lần vẫn an toàn.

Chạy: python thingsboard/provision.py
"""
import argparse
import json
import os
import sys
import uuid

import requests

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DEFAULT_CONFIG = os.path.join(os.path.dirname(BASE_DIR), "config.json")
WIDGET_FQN = "nhom10_lab6_attendance"
WIDGET_NAME = "Lab6 - Bảng điểm danh"
DASHBOARD_TITLE = "Lab 6 - Diem danh khuon mat (Nhom 10)"
DATA_KEYS = ["timestamp", "room_id", "student_name", "student_id", "confidence", "client_id"]
DAY_MS = 24 * 3600 * 1000


class Api:
    def __init__(self, url, email, password):
        self.url = url.rstrip("/")
        self.session = requests.Session()
        token = self.call("POST", "/api/auth/login", json={"username": email, "password": password})["token"]
        self.session.headers["X-Authorization"] = "Bearer " + token

    def call(self, method, path, allow_404=False, **kwargs):
        try:
            response = self.session.request(method, self.url + path, timeout=20, **kwargs)
        except requests.RequestException as error:
            sys.exit(f"Không kết nối được ThingsBoard tại {self.url}: {error}\n"
                     "Chạy docker compose up -d trong LAB4/server, chờ khoảng 1 phút rồi thử lại.")
        if response.status_code == 404 and allow_404:
            return None
        if response.status_code == 401 and path.endswith("/login"):
            sys.exit("Đăng nhập tenant admin thất bại: chạy LAB4/thingsboard/provision.py trước, "
                     "hoặc sửa tài khoản trong LAB6/config.json.")
        if not response.ok:
            sys.exit(f"{method} {path} -> HTTP {response.status_code}: {response.text[:500]}")
        return response.json() if response.content else None

    def find(self, path, field, value):
        page = 0
        while True:
            data = self.call("GET", path, params={"pageSize": 100, "page": page, "textSearch": value})
            for item in data["data"]:
                if item.get(field) == value:
                    return item
            if not data["hasNext"]:
                return None
            page += 1


def ensure_profile(api, name):
    profile = api.find("/api/deviceProfileInfos", "name", name)
    if profile:
        print(f"[=] Device profile {name}")
        return profile["id"]
    profile = api.call("POST", "/api/deviceProfile", json={
        "name": name, "description": "Lab 6: mỗi phòng điểm danh là một device", "type": "DEFAULT",
        "transportType": "DEFAULT", "provisionType": "DISABLED", "defaultRuleChainId": None,
        "profileData": {"configuration": {"type": "DEFAULT"}, "transportConfiguration": {"type": "DEFAULT"},
                        "provisionConfiguration": {"type": "DISABLED", "provisionDeviceSecret": None},
                        "alarms": None}})
    print(f"[+] Tạo device profile {name}")
    return profile["id"]


def ensure_device(api, room_id, room, profile_id):
    name, token = room["device"], room["token"]
    device = api.call("GET", "/api/tenant/devices", params={"deviceName": name}, allow_404=True)
    if device is None:
        api.call("POST", "/api/device", params={"accessToken": token}, json={
            "name": name, "label": f"Phòng {room_id}", "deviceProfileId": profile_id})
        print(f"[+] Tạo device {name} (token {token})")
        return
    credentials = api.call("GET", f"/api/device/{device['id']['id']}/credentials")
    if credentials.get("credentialsId") != token:
        credentials.update({"credentialsType": "ACCESS_TOKEN", "credentialsId": token, "credentialsValue": None})
        api.call("POST", "/api/device/credentials", json=credentials)
        print(f"[+] Đổi token của {name} thành {token}")
    else:
        print(f"[=] Device {name}")


def read(name):
    with open(os.path.join(BASE_DIR, "widget", name), encoding="utf-8") as f:
        return f.read()


def widget_config(datasources):
    return {"showTitle": False, "title": "Điểm danh", "backgroundColor": "#ffffff", "color": "rgba(0, 0, 0, 0.87)",
            "padding": "0px", "margin": "0px", "borderRadius": "8px", "dropShadow": True, "enableFullscreen": False,
            "widgetStyle": {}, "widgetCss": "", "titleStyle": {}, "showTitleIcon": False, "pageSize": 1024,
            "noDataDisplayMessage": "", "actions": {}, "settings": {}, "datasources": datasources,
            "useDashboardTimewindow": True, "displayTimewindow": False, "enableDataExport": False}


def ensure_widget(api):
    descriptor = {"type": "timeseries", "sizeX": 24, "sizeY": 14, "resources": [], "templateHtml": "",
                  "templateCss": read("attendance.css"), "controllerScript": read("attendance.js"),
                  "settingsForm": [], "dataKeySettingsForm": [],
                  "defaultConfig": json.dumps(widget_config([]), ensure_ascii=False)}
    body = {"fqn": WIDGET_FQN, "name": WIDGET_NAME, "deprecated": False, "scada": False, "tags": [],
            "description": "Lab 6: bảng điểm danh, lọc theo phòng/sinh viên, tải CSV và Excel",
            "descriptor": descriptor}
    existing = api.call("GET", "/api/widgetType", params={"fqn": "tenant." + WIDGET_FQN}, allow_404=True)
    if existing:
        body.update({"id": existing["id"], "version": existing.get("version")})
    api.call("POST", "/api/widgetType", json=body)
    print(f"[{'~' if existing else '+'}] Widget {WIDGET_NAME}")


def ensure_dashboard(api, profile_name):
    alias_id = str(uuid.uuid5(uuid.NAMESPACE_DNS, "nt532-lab6-rooms"))
    widget_id = str(uuid.uuid5(uuid.NAMESPACE_DNS, "nt532-lab6-attendance"))
    datasource = {"type": "entity", "name": None, "entityAliasId": alias_id, "filterId": None, "dataKeys": [
        {"name": key, "type": "timeseries", "label": key, "color": "#1f5fae", "settings": {},
         "_hash": round(0.11 + i / 100, 2)} for i, key in enumerate(DATA_KEYS)]}
    timewindow = {"selectedTab": 0,
                  "realtime": {"realtimeType": 0, "interval": 1000, "timewindowMs": DAY_MS,
                               "quickInterval": "CURRENT_DAY"},
                  "history": {"historyType": 0, "interval": 1000, "timewindowMs": 7 * DAY_MS,
                              "quickInterval": "CURRENT_DAY"},
                  "aggregation": {"type": "NONE", "limit": 25000}}
    position = {"sizeX": 24, "sizeY": 14, "row": 0, "col": 0}
    configuration = {
        "description": "Lab 6 (NT532.R12 - Nhóm 10): điểm danh bằng khuôn mặt qua Kafka + FaceNet",
        "widgets": {widget_id: dict(position, id=widget_id, typeFullFqn="tenant." + WIDGET_FQN, type="timeseries",
                                    config=widget_config([datasource]))},
        "states": {"default": {"name": "Điểm danh", "root": True, "layouts": {"main": {
            "widgets": {widget_id: position},
            "gridSettings": {"backgroundColor": "#eef2f7", "columns": 24, "margin": 10, "outerMargin": True,
                             "backgroundSizeMode": "100%", "autoFillHeight": True, "mobileAutoFillHeight": False,
                             "mobileRowHeight": 70, "layoutType": "default"}}}}},
        "entityAliases": {alias_id: {"id": alias_id, "alias": "Phòng điểm danh", "filter": {
            "type": "deviceType", "resolveMultiple": True, "deviceTypes": [profile_name], "deviceNameFilter": ""}}},
        "filters": {}, "timewindow": timewindow,
        "settings": {"stateControllerId": "entity", "showTitle": False, "showDashboardsSelect": False,
                     "showEntitiesSelect": False, "showDashboardTimewindow": True, "showDashboardExport": False,
                     "toolbarAlwaysOpen": True, "hideToolbar": False}}
    found = api.find("/api/tenant/dashboards", "title", DASHBOARD_TITLE)
    dashboard = api.call("GET", f"/api/dashboard/{found['id']['id']}") if found else {"title": DASHBOARD_TITLE}
    dashboard["configuration"] = configuration
    dashboard = api.call("POST", "/api/dashboard", json=dashboard)
    print(f"[{'~' if found else '+'}] Dashboard {DASHBOARD_TITLE}")
    return dashboard["id"]["id"]


def main():
    for stream in (sys.stdout, sys.stderr):
        stream.reconfigure(encoding="utf-8")
    parser = argparse.ArgumentParser(description="Lab 6: khởi tạo device phòng và dashboard điểm danh")
    parser.add_argument("--config", default=DEFAULT_CONFIG)
    args = parser.parse_args()
    with open(args.config, encoding="utf-8") as f:
        config = json.load(f)
    tb = config["thingsboard"]
    api = Api(tb["url"], tb["tenant_admin"]["email"], tb["tenant_admin"]["password"])
    profile_id = ensure_profile(api, tb["device_profile"])
    for room_id, room in config["rooms"].items():
        ensure_device(api, room_id, room, profile_id)
    ensure_widget(api)
    dashboard_id = ensure_dashboard(api, tb["device_profile"])
    print(f"\nDashboard: {api.url}/dashboards/{dashboard_id}\nĐăng nhập: {tb['tenant_admin']['email']}")


if __name__ == "__main__":
    main()
