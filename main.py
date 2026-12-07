from __future__ import annotations

import asyncio
import json
import math
import shlex
import sqlite3
import time
import zlib
from collections import defaultdict
from contextlib import closing, contextmanager
from datetime import UTC, datetime
from pathlib import Path
from urllib.parse import quote

import aiohttp

from astrbot.api import AstrBotConfig, logger
from astrbot.api.event import AstrMessageEvent, MessageChain, filter
from astrbot.api.platform import MessageSession, MessageType
from astrbot.api.star import Context, Star, StarTools, register
from astrbot.api.web import error_response, json_response, request
from astrbot.core.utils.t2i.network_strategy import ASTRBOT_T2I_DEFAULT_ENDPOINT

API_BASE_URL = "https://api.waqi.info"
PLUGIN_NAME = "astrbot_plugin_aqi-subscr"
DATA_DIRECTORY_NAME = "astrbot_plugin_aqi-subscr"
HISTORY_PAGE_SIZE = 50
DEFAULT_AQI_CHANGE_THRESHOLD = 10
MAX_AQI_CHANGE_THRESHOLD = 2**53 - 1
CITY_CARD_TEMPLATE = Path(__file__).with_name("city_card.html")
POLLUTANTS = (
    ("pm25", "PM2.5"),
    ("pm10", "PM10"),
    ("o3", "O₃"),
    ("no2", "NO₂"),
    ("so2", "SO₂"),
    ("co", "CO"),
)
AQI_LEVELS = (
    (50, "Good", "#00834b"),
    (100, "Moderate", "#f5cf56"),
    (150, "Unhealthy for Sensitive Groups", "#ee8b28"),
    (200, "Unhealthy", "#bc303f"),
    (300, "Very Unhealthy", "#78508b"),
    (math.inf, "Hazardous", "#742738"),
)
TREND_WINDOW_SECONDS = 24 * 60 * 60


@register(
    PLUGIN_NAME,
    "midoritsu",
    "通过 WAQI 查询并订阅空气质量信息",
    "1.1",
)
class IQAirSubscriptionPlugin(Star):
    def __init__(self, context: Context, config: AstrBotConfig):
        super().__init__(context)
        self.config = config
        self.database_path = self._plugin_data_directory() / "subscriptions.sqlite3"
        self.http_session: aiohttp.ClientSession | None = None
        self.poll_task: asyncio.Task | None = None
        self.config_lock = asyncio.Lock()

    @staticmethod
    def _plugin_data_directory() -> Path:
        """Use the original data folder name to preserve existing subscriptions."""
        return StarTools.get_data_dir(DATA_DIRECTORY_NAME)

    async def initialize(self) -> None:
        self.http_session = aiohttp.ClientSession(
            timeout=aiohttp.ClientTimeout(total=15)
        )
        await asyncio.to_thread(self._initialize_database)
        self._restore_qq_group_scenes()
        self._register_management_routes()
        self.poll_task = asyncio.create_task(self._poll_loop())

    async def terminate(self) -> None:
        if self.poll_task:
            self.poll_task.cancel()
            await asyncio.gather(self.poll_task, return_exceptions=True)
        if self.http_session:
            await self.http_session.close()
            self.http_session = None

    def _register_management_routes(self) -> None:
        routes = (
            ("settings", "GET", self._view_settings, "查看 WAQI 配置状态"),
            ("settings", "POST", self._view_save_settings, "保存 WAQI 设置"),
            ("subscriptions", "GET", self._view_subscriptions, "查看活跃订阅"),
            (
                "subscriptions/cancel",
                "POST",
                self._view_cancel_subscription,
                "取消会话订阅",
            ),
            ("history/targets", "GET", self._view_history_targets, "查看历史目标"),
            ("history/records", "GET", self._view_history_records, "查看历史条目"),
            ("history/detail", "GET", self._view_history_detail, "读取完整响应"),
        )
        for path, method, handler, description in routes:
            self.context.register_web_api(
                f"/{PLUGIN_NAME}/{path}", handler, [method], description
            )

    async def _view_settings(self):
        return json_response(
            {
                "configured": bool(self._api_key()),
                "aqi_change_threshold": self._aqi_change_threshold(),
            }
        )

    async def _view_save_settings(self):
        payload = await request.json(default={})
        if not isinstance(payload, dict):
            return error_response("配置参数无效。")

        updates = {}
        if "api_key" in payload:
            key = payload["api_key"]
            if (
                not isinstance(key, str)
                or not key.strip()
                or any(char.isspace() for char in key.strip())
            ):
                return error_response("请输入有效的 WAQI API Key。")
            updates["api_key"] = key.strip()
        if "aqi_change_threshold" in payload:
            threshold = payload["aqi_change_threshold"]
            if not self._valid_aqi_change_threshold(threshold):
                return error_response("AQI 推送阈值必须是非负整数。")
            updates["aqi_change_threshold"] = threshold
        if not updates:
            return error_response("请提供要保存的设置。")

        async with self.config_lock:
            previous = {key: self.config[key] for key in updates if key in self.config}
            try:
                await self.config.save_config_async(updates)
            except OSError:
                for key, value in updates.items():
                    if self.config.get(key) == value:
                        if key in previous:
                            self.config[key] = previous[key]
                        else:
                            self.config.pop(key, None)
                logger.error("无法保存 WAQI 设置")
                return error_response("配置保存失败，请重试。", status_code=500)
            return await self._view_settings()

    async def _view_subscriptions(self):
        items = await asyncio.to_thread(self._management_subscriptions)
        return json_response({"items": items})

    async def _view_cancel_subscription(self):
        payload = await request.json(default={})
        if not isinstance(payload, dict):
            return error_response("订阅参数无效。")
        session = payload.get("session_origin")
        kind = payload.get("kind")
        target = payload.get("target")
        if (
            not isinstance(session, str)
            or not session
            or not self._valid_session_origin(session)
            or kind not in ("city", "station")
            or not isinstance(target, str)
            or not target
        ):
            return error_response("订阅参数无效。")
        removed = await asyncio.to_thread(
            self._remove_subscription, session, kind, target
        )
        return json_response({"removed": removed})

    async def _view_history_targets(self):
        items = await asyncio.to_thread(self._history_targets, self._retention_days())
        return json_response({"items": items})

    async def _view_history_records(self):
        kind = request.query.get("kind")
        target = request.query.get("target")
        before_time = request.query.get("before_time", type=int)
        before_id = request.query.get("before_id", type=int)
        cursor_requested = (
            request.query.get("before_time") is not None
            or request.query.get("before_id") is not None
        )
        if (
            kind not in {"feed", "city", "station", "geo", "here", "map", "search"}
            or not target
            or (kind == "feed" and self._parse_waqi_idx(target) is None)
            or (
                cursor_requested
                and (
                    before_time is None
                    or not 0 <= before_time < 2**63
                    or before_id is None
                    or not 0 < before_id < 2**63
                )
            )
        ):
            return error_response("历史记录查询参数无效。")
        cursor = (before_time, before_id) if cursor_requested else None
        items, next_cursor = await asyncio.to_thread(
            self._history_records, kind, target, cursor, self._retention_days()
        )
        return json_response({"items": items, "next_cursor": next_cursor})

    async def _view_history_detail(self):
        record_id = request.query.get("id", type=int)
        if record_id is None or not 0 < record_id < 2**63:
            return error_response("记录编号无效。")
        try:
            record = await asyncio.to_thread(
                self._history_detail, record_id, self._retention_days()
            )
        except (zlib.error, UnicodeError):
            logger.exception("无法解压 WAQI 历史记录 %s", record_id)
            return error_response("该记录的内容无法读取。", status_code=500)
        if record is None:
            return error_response("该记录已过期或不存在。", status_code=404)
        return json_response(record)

    @filter.command("aqi")
    async def aqi(self, event: AstrMessageEvent):
        """查询、订阅或管理当前会话的 WAQI 空气质量数据。"""
        if event.platform_meta.name != "qq_official":
            yield self._plain_reply(event, "此插件当前仅支持 QQ 官方机器人平台。")
            return
        if event.get_message_type() not in {
            MessageType.FRIEND_MESSAGE,
            MessageType.GROUP_MESSAGE,
        }:
            yield self._plain_reply(event, "请在 QQ 私聊或群聊中使用此命令。")
            return

        try:
            arguments = shlex.split(event.message_str.strip())
        except ValueError:
            yield self._plain_reply(event, self._usage())
            return
        if arguments and arguments[0].lower().lstrip("/") == "aqi":
            arguments = arguments[1:]
        if not arguments or arguments[0].lower() in {"help", "帮助"}:
            yield self._plain_reply(event, self._usage())
            return

        action = arguments[0].lower()
        if action in {"list", "列表"}:
            subscriptions = await asyncio.to_thread(
                self._subscription_display_items, event.unified_msg_origin
            )
            if not subscriptions:
                yield self._plain_reply(event, "当前会话还没有订阅。")
                return
            lines = [
                f"{kind} {waqi_idx or target} {display_name}"
                for kind, target, waqi_idx, display_name in subscriptions
            ]
            yield self._plain_reply(event, "当前会话的订阅：\n" + "\n".join(lines))
            return

        if action in {"sub", "subscribe", "订阅", "unsub", "unsubscribe", "取消订阅"}:
            async for result in self._handle_subscription_command(event, arguments):
                yield result
            return

        if action == "query":
            arguments = arguments[1:]
        if not arguments:
            yield self._plain_reply(event, self._usage())
            return
        if arguments[0].lower() == "here":
            yield self._plain_reply(
                event, "IP 定位命令已移除，请使用 /aqi geo 或按城市查询。"
            )
            return
        if not self._api_key():
            yield self._plain_reply(event, "请先在插件后台配置 WAQI API Key。")
            return

        try:
            kind, target, response = await self._query_api(arguments)
        except Exception as exc:
            logger.warning("WAQI 查询失败：%s", exc)
            yield self._plain_reply(event, f"WAQI 查询失败：{exc}")
            return
        try:
            await asyncio.to_thread(
                self._save_query, kind, target, response, event.message_str
            )
        except sqlite3.Error:
            logger.exception("写入 WAQI 查询记录失败")
        if kind in {"search", "map", "geo"}:
            reply = self._format_station_list(response, geo=(kind == "geo"))
        else:
            reply = self._format_feed_summary(self._feed_details(response, target))
        yield self._plain_reply(event, reply)

    async def _handle_subscription_command(
        self, event: AstrMessageEvent, arguments: list[str]
    ):
        if len(arguments) != 3:
            yield self._plain_reply(event, self._usage())
            return

        operation = arguments[0].lower()
        try:
            kind, target = self._parse_typed_target(arguments[1], arguments[2])
        except ValueError as exc:
            yield self._plain_reply(event, str(exc))
            return

        if operation in {"sub", "subscribe", "订阅"}:
            if not self._api_key():
                yield self._plain_reply(event, "请先在插件后台配置 WAQI API Key。")
                return
            added = await asyncio.to_thread(
                self._add_subscription,
                event.unified_msg_origin,
                kind,
                target,
            )
            if added:
                yield self._plain_reply(
                    event,
                    f"已订阅 {kind} {target}，AQI 变化超过后台设定的阈值时会推送。",
                )
            else:
                yield self._plain_reply(event, f"当前会话已订阅 {kind} {target}。")
            return

        removed = await asyncio.to_thread(
            self._remove_subscription,
            event.unified_msg_origin,
            kind,
            target,
        )
        if removed:
            yield self._plain_reply(event, f"已取消订阅 {kind} {target}。")
        else:
            yield self._plain_reply(event, f"当前会话未订阅 {kind} {target}。")

    async def _poll_loop(self) -> None:
        while True:
            try:
                await self._poll_subscriptions()
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("WAQI 订阅轮询出现未处理错误")
            await asyncio.sleep(self._poll_interval_minutes() * 60)

    async def _poll_subscriptions(self) -> None:
        await asyncio.to_thread(
            self._prune_expired_observations, self._retention_days()
        )
        if not self._api_key():
            return

        subscriptions = await asyncio.to_thread(self._get_all_subscriptions)
        recipients: dict[tuple[str, str], set[str]] = defaultdict(set)
        for session_origin, kind, target in subscriptions:
            recipients[(kind, target)].add(session_origin)
        if not recipients:
            return

        for (kind, target), session_origins in recipients.items():
            try:
                response = await self._fetch_air_quality(kind, target)
                waqi_time = self._get_observation_time(response)
            except Exception as exc:
                logger.warning("WAQI 订阅查询失败（%s %s）：%s", kind, target, exc)
                continue

            try:
                is_new_observation, previous_aqi = await asyncio.to_thread(
                    self._record_observation,
                    kind,
                    target,
                    waqi_time,
                    response,
                    self._retention_days(),
                )
            except Exception:
                logger.exception("写入 WAQI 历史记录失败（%s %s）", kind, target)
                continue
            if not is_new_observation:
                continue

            current_aqi = self._get_aqi(response)
            if (
                previous_aqi is None
                or current_aqi is None
                or abs(current_aqi - previous_aqi) <= self._aqi_change_threshold()
            ):
                continue

            notification = self._format_notification(
                response, target, previous_aqi, current_aqi
            )
            active_sessions = await asyncio.to_thread(
                self._target_sessions, kind, target
            )
            for session_origin in session_origins.intersection(active_sessions):
                try:
                    message = (
                        MessageChain()
                        .message(notification)
                        .use_t2i(False)
                        .use_markdown(False)
                    )
                    sent = await self.context.send_message(session_origin, message)
                    if not sent:
                        logger.warning("未找到订阅对应的平台会话：%s", session_origin)
                except Exception:
                    logger.exception("向订阅会话推送 WAQI 数据失败：%s", session_origin)

    @staticmethod
    def _get_observation_time(payload: dict) -> str:
        data = payload.get("data")
        observation_time = data.get("time") if isinstance(data, dict) else None
        if not isinstance(observation_time, dict):
            raise ValueError("WAQI 响应缺少 data.time，无法判断观测是否更新")
        for field in ("v", "iso", "s"):
            value = observation_time.get(field)
            if value is not None and str(value).strip():
                return f"{field}:{value}"
        raise ValueError("WAQI 响应的 data.time 缺少有效时间字段")

    @classmethod
    def _get_aqi(cls, payload: object) -> float | None:
        data = payload.get("data") if isinstance(payload, dict) else None
        return cls._card_number(data.get("aqi")) if isinstance(data, dict) else None

    @staticmethod
    def _card_number(value: object) -> float | None:
        if not isinstance(value, (int, float, str)) or isinstance(value, bool):
            return None
        try:
            number = float(value)
        except (OverflowError, ValueError):
            return None
        return number if math.isfinite(number) and number >= 0 else None

    @classmethod
    def _card_observation_time(cls, data: dict) -> datetime | None:
        timing = data.get("time")
        if not isinstance(timing, dict):
            return None
        # Some WAQI feeds disagree between v and iso. Prefer a time with an
        # explicit offset, including in older records that only have s and tz.
        iso = timing.get("iso")
        local, offset = timing.get("s"), timing.get("tz")
        local_with_offset = (
            f"{local}{offset}"
            if isinstance(local, str) and isinstance(offset, str)
            else None
        )
        for value in (iso, local_with_offset):
            if isinstance(value, str):
                try:
                    observed = datetime.fromisoformat(value)
                except ValueError:
                    continue
                if observed.tzinfo is not None:
                    return observed
        timestamp = cls._card_number(timing.get("v"))
        if timestamp is not None:
            try:
                return datetime.fromtimestamp(timestamp, UTC)
            except (OSError, OverflowError, ValueError):
                pass
        return None

    @classmethod
    def _pollutant_values(cls, data: dict) -> dict[str, float]:
        readings = data.get("iaqi")
        if not isinstance(readings, dict):
            return {}
        values = {}
        for key, _ in POLLUTANTS:
            reading = readings.get(key)
            if (
                isinstance(reading, dict)
                and (value := cls._card_number(reading.get("v"))) is not None
            ):
                values[key] = value
        return values

    @classmethod
    def _feed_details(cls, response: dict, target: str) -> dict:
        data = response.get("data")
        if not isinstance(data, dict):
            data = {}

        station_name = cls._localized_target_name(response, target)
        aqi = cls._get_aqi(response)
        aqi_text = f"{aqi:g}" if aqi is not None else "—"
        level, color = next(
            (
                (label, color)
                for limit, label, color in AQI_LEVELS
                if aqi is not None and aqi <= limit
            ),
            ("Unavailable", "#617078"),
        )
        observed = cls._card_observation_time(data)
        updated = (
            observed.isoformat(sep=" ", timespec="minutes")
            if observed
            else "Unavailable"
        )
        values = cls._pollutant_values(data)
        dominant = dict(POLLUTANTS).get(str(data.get("dominentpol")))
        sources = data.get("attributions")
        attributions = (
            [
                source["name"]
                for source in sources
                if isinstance(source, dict)
                and isinstance(source.get("name"), str)
                and source["name"].strip()
            ]
            if isinstance(sources, list)
            else []
        )
        return {
            "station_name": station_name,
            "aqi": aqi_text,
            "level": level,
            "color": color,
            "updated": updated,
            "dominant": dominant,
            "pollutants": [
                {"label": label, "value": f"{values[key]:g}" if key in values else "—"}
                for key, label in POLLUTANTS
            ],
            "attributions": attributions,
        }

    @staticmethod
    def _format_feed_summary(details: dict) -> str:
        readings = "\n".join(
            f"  - {item['label']} {item['value']}" for item in details["pollutants"]
        )
        message = (
            f"{details['station_name']}\nAQI {details['aqi']} · {details['level']}\n"
            f"Updated {details['updated']}\nAQI sub-indices:\n{readings}"
        )
        if details["attributions"]:
            message += "\nSources: " + "; ".join(details["attributions"])
        return message

    async def _render_feed_image(self, response: dict, target: str) -> str:
        """Render the detail card for future use by chat commands."""
        details = self._feed_details(response, target)
        history = {}
        waqi_idx = self._get_waqi_idx(response)
        if waqi_idx is not None:
            try:
                history = await asyncio.to_thread(
                    self._pollutant_trends, waqi_idx, time.time()
                )
            except sqlite3.Error:
                logger.exception("读取 WAQI 趋势记录失败（%s）", waqi_idx)
        for (key, _), item in zip(POLLUTANTS, details["pollutants"], strict=True):
            item["trend"] = history.get(key, [])
        template = await asyncio.to_thread(
            CITY_CARD_TEMPLATE.read_text, encoding="utf-8"
        )
        async with asyncio.timeout(20):
            return await self.context.html_renderer.render_custom_template(
                template,
                details,
                return_url=True,
                options={"type": "jpeg", "quality": 90},
                endpoint=ASTRBOT_T2I_DEFAULT_ENDPOINT,
            )

    @staticmethod
    def _parse_waqi_idx(value: object) -> int | None:
        if (
            isinstance(value, str)
            and len(value) <= 20
            and value.removeprefix("-").isdecimal()
        ):
            value = int(value)
        if type(value) is int and -(2**63) <= value < 2**63:
            return value
        return None

    @classmethod
    def _get_waqi_idx(cls, payload: object) -> int | None:
        data = payload.get("data") if isinstance(payload, dict) else None
        return cls._parse_waqi_idx(data.get("idx")) if isinstance(data, dict) else None

    @classmethod
    def _localized_target_name(cls, payload: object, fallback: str) -> str:
        data = payload.get("data") if isinstance(payload, dict) else None
        city = data.get("city") if isinstance(data, dict) else None
        name = city.get("name") if isinstance(city, dict) else None
        return cls._localized_name(name, fallback)

    @staticmethod
    def _localized_name(name: object, fallback: str) -> str:
        if not isinstance(name, str) or not name.strip():
            return fallback

        name = name.strip()
        for opening, closing_mark in (("(", ")"), ("（", "）")):
            start = name.find(opening)
            end = name.find(closing_mark, start + 1) if start >= 0 else -1
            if end > start:
                localized_name = name[start + 1 : end].strip()
                if localized_name:
                    return localized_name
        return name

    @classmethod
    def _format_notification(
        cls,
        payload: dict,
        target: str,
        previous_aqi: float,
        current_aqi: float,
    ) -> str:
        change = "改善" if current_aqi < previous_aqi else "恶化"
        details = cls._feed_details(payload, target)
        return (
            f"{details['station_name']} · 空气质量{change}（AQI "
            f"{previous_aqi:g} → {current_aqi:g}）\nUpdated {details['updated']}"
        )

    async def _query_api(self, arguments: list[str]) -> tuple[str, str, dict]:
        action = arguments[0].lower()
        if action == "search" and len(arguments) >= 2:
            keyword = " ".join(arguments[1:])
            return (
                action,
                keyword,
                await self._fetch_api("v2/search/", {"keyword": keyword}),
            )
        if action == "geo" and len(arguments) == 3:
            latitude, longitude = self._parse_coordinates(arguments[1:])
            return (
                action,
                f"{latitude}, {longitude}",
                await self._fetch_api(f"feed/geo:{latitude};{longitude}/"),
            )
        if action == "map" and len(arguments) == 5:
            coordinates = self._parse_coordinates(arguments[1:])
            if coordinates[0] < coordinates[2]:
                raise ValueError("地图范围应按北、西、南、东顺序填写。")
            latlng = ",".join(str(value) for value in coordinates)
            return (
                action,
                latlng,
                await self._fetch_api("v2/map/bounds/", {"latlng": latlng}),
            )
        if action in {"search", "geo", "map"}:
            raise ValueError(self._usage())

        query = " ".join(arguments).strip()
        kind, target = self._parse_target(query)
        return kind, target, await self._fetch_air_quality(kind, target)

    @staticmethod
    def _parse_coordinates(values: list[str]) -> tuple[float, ...]:
        try:
            coordinates = tuple(float(value) for value in values)
        except ValueError as exc:
            raise ValueError("经纬度必须是数字。") from exc
        if len(coordinates) == 2:
            latitude, longitude = coordinates
            if not -90 <= latitude <= 90 or not -180 <= longitude <= 180:
                raise ValueError("经纬度超出有效范围。")
        elif len(coordinates) == 4:
            north, west, south, east = coordinates
            if not (
                -90 <= north <= 90
                and -90 <= south <= 90
                and -180 <= west <= 180
                and -180 <= east <= 180
            ):
                raise ValueError("地图边界坐标超出有效范围。")
        return coordinates

    async def _fetch_air_quality(self, kind: str, target: str) -> dict:
        if kind == "station":
            endpoint = f"feed/@{target}/"
        else:
            endpoint = f"feed/{quote(target, safe='')}/"
        return await self._fetch_api(endpoint)

    async def _fetch_api(self, endpoint: str, params: dict | None = None) -> dict:
        if self.http_session is None:
            raise RuntimeError("WAQI 请求客户端尚未初始化")
        request_params = {"token": self._api_key()}
        if params:
            request_params.update(params)
        try:
            async with self.http_session.get(
                f"{API_BASE_URL}/{endpoint}", params=request_params
            ) as response:
                response.raise_for_status()
                payload = await response.json(content_type=None)
        except aiohttp.ClientResponseError as exc:
            # aiohttp's exception text can include the token in the request URL.
            raise RuntimeError(f"WAQI 返回 HTTP {exc.status}") from None
        except (aiohttp.ClientError, TimeoutError):
            raise RuntimeError("无法连接 WAQI，请稍后重试。") from None
        if not isinstance(payload, dict):
            raise RuntimeError("WAQI 返回的数据格式无效")
        if payload.get("status") != "ok":
            raise RuntimeError(str(payload.get("data", "未知 API 错误")))
        return payload

    @classmethod
    def _format_station_list(cls, payload: dict, *, geo: bool = False) -> str:
        stations = payload.get("data")
        if geo and isinstance(stations, dict):
            stations = [{"uid": stations.get("idx"), "station": stations.get("city")}]
        if not isinstance(stations, list):
            return "WAQI 响应缺少站点数据。"

        rows = []
        example_id = "站点ID"
        for item in stations:
            if not isinstance(item, dict):
                continue
            station_id = str(item.get("uid"))
            if not station_id.isdigit():
                continue
            station = item.get("station")
            name = station.get("name") if isinstance(station, dict) else None
            display_name = " ".join(cls._localized_name(name, "未知站点").split())
            if not rows:
                example_id = station_id
            rows.append(f"{station_id} {display_name}")

        tips = (
            f"tips: 使用 /aqi @{example_id} 查询监测站，"
            f"使用 /aqi sub station {example_id} 订阅监测站"
        )
        return "\n".join([f"共查询到{len(rows)}个站点", *rows, tips])

    @staticmethod
    def _parse_target(value: str) -> tuple[str, str]:
        if value.startswith("@"):
            return IQAirSubscriptionPlugin._parse_typed_target("station", value[1:])
        return IQAirSubscriptionPlugin._parse_typed_target("city", value)

    @staticmethod
    def _parse_typed_target(kind: str, value: str) -> tuple[str, str]:
        kind = kind.lower()
        if kind in {"city", "城市"}:
            target = value.strip()
            if not target:
                raise ValueError("城市名称不能为空。")
            return "city", target
        if kind in {"station", "站点", "监测站"}:
            target = value.strip().removeprefix("@")
            if not target.isdigit():
                raise ValueError("监测站 ID 必须为数字，可通过 WAQI Search API 获取。")
            return "station", target
        raise ValueError("类型应为 city 或 station。")

    def _api_key(self) -> str:
        return str(self.config.get("api_key", "")).strip()

    def _poll_interval_minutes(self) -> int:
        try:
            return max(1, int(self.config.get("poll_interval_minutes", 30)))
        except (TypeError, ValueError):
            return 30

    @staticmethod
    def _valid_aqi_change_threshold(value: object) -> bool:
        return type(value) is int and 0 <= value <= MAX_AQI_CHANGE_THRESHOLD

    def _aqi_change_threshold(self) -> int:
        value = self.config.get("aqi_change_threshold", DEFAULT_AQI_CHANGE_THRESHOLD)
        return (
            value
            if self._valid_aqi_change_threshold(value)
            else DEFAULT_AQI_CHANGE_THRESHOLD
        )

    @staticmethod
    def _plain_reply(event: AstrMessageEvent, text: str):
        return event.plain_result(text).use_t2i(False).use_markdown(False)

    def _retention_days(self) -> int:
        try:
            return max(1, int(self.config.get("history_retention_days", 7)))
        except (TypeError, ValueError):
            return 7

    @staticmethod
    def _usage() -> str:
        return (
            "WAQI 命令用法：\n"
            "/aqi chengdu 或 /aqi 成都：查询城市\n"
            "/aqi @1450：查询站点\n"
            "/aqi search chengdu/成都：搜索城市或站点\n"
            "/aqi geo 30.6 104.0：查询坐标附近站点（纬 经，负数代表南/西）\n"
            "/aqi map 31.0 103.7 30.0 104.4：查询地图范围（纬 经，负数代表南/西）\n"
            "/aqi sub city chengdu：订阅城市\n"
            "/aqi sub station 1450：订阅监测站\n"
            "/aqi unsub city chengdu：取消城市订阅\n"
            "/aqi unsub station 1450：取消站点订阅\n"
            "/aqi list：查看当前会话订阅"
        )

    @contextmanager
    def _connect_database(self):
        with closing(sqlite3.connect(self.database_path, timeout=15)) as connection:
            connection.row_factory = sqlite3.Row
            with connection:
                yield connection

    def _initialize_database(self) -> None:
        self.database_path.parent.mkdir(parents=True, exist_ok=True)
        with self._connect_database() as connection:
            connection.execute("PRAGMA journal_mode = WAL")
            connection.execute("BEGIN IMMEDIATE")
            connection.execute(
                """CREATE TABLE IF NOT EXISTS subscriptions (
                    session_origin TEXT NOT NULL,
                    kind TEXT NOT NULL CHECK(kind IN ('city', 'station')),
                    target TEXT NOT NULL,
                    created_at INTEGER NOT NULL,
                    PRIMARY KEY (session_origin, kind, target)
                )"""
            )
            connection.execute(
                """CREATE TABLE IF NOT EXISTS observations (
                    id INTEGER PRIMARY KEY,
                    kind TEXT NOT NULL,
                    target TEXT NOT NULL,
                    observed_at INTEGER NOT NULL,
                    response_zlib BLOB NOT NULL,
                    source TEXT NOT NULL DEFAULT 'subscription',
                    waqi_idx INTEGER,
                    command TEXT
                )"""
            )
            columns = {
                column["name"]
                for column in connection.execute("PRAGMA table_info(observations)")
            }
            if "source" not in columns:
                # All observations written by older versions came from polling.
                connection.execute(
                    "ALTER TABLE observations ADD COLUMN "
                    "source TEXT NOT NULL DEFAULT 'subscription'"
                )
            self._delete_expired_observations(connection, self._retention_days())
            if "waqi_idx" not in columns:
                connection.execute(
                    "ALTER TABLE observations ADD COLUMN waqi_idx INTEGER"
                )
                self._backfill_waqi_indices(connection)
            if "command" not in columns:
                connection.execute("ALTER TABLE observations ADD COLUMN command TEXT")
            connection.execute(
                "CREATE INDEX IF NOT EXISTS observations_time_idx "
                "ON observations(observed_at)"
            )
            connection.execute(
                "CREATE INDEX IF NOT EXISTS observations_target_time_idx "
                "ON observations(kind, target, observed_at DESC, id DESC)"
            )
            connection.execute(
                "CREATE INDEX IF NOT EXISTS observations_waqi_idx_time_idx "
                "ON observations(waqi_idx, observed_at DESC, id DESC) "
                "WHERE waqi_idx IS NOT NULL"
            )

    def _backfill_waqi_indices(self, connection: sqlite3.Connection) -> None:
        # Recover the station identity from the original response for each row.
        for row in connection.execute("SELECT id, response_zlib FROM observations"):
            try:
                response = json.loads(zlib.decompress(row["response_zlib"]))
            except (TypeError, ValueError, zlib.error):
                logger.warning("无法从 WAQI 历史记录 %s 回填站点 ID", row["id"])
                continue
            waqi_idx = self._get_waqi_idx(response)
            if waqi_idx is not None:
                connection.execute(
                    "UPDATE observations SET waqi_idx = ? WHERE id = ?",
                    (waqi_idx, row["id"]),
                )

    def _add_subscription(self, session_origin: str, kind: str, target: str) -> bool:
        with self._connect_database() as connection:
            cursor = connection.execute(
                "INSERT OR IGNORE INTO subscriptions "
                "(session_origin, kind, target, created_at) VALUES (?, ?, ?, ?)",
                (session_origin, kind, target, int(time.time())),
            )
            return cursor.rowcount > 0

    def _remove_subscription(self, session_origin: str, kind: str, target: str) -> bool:
        with self._connect_database() as connection:
            cursor = connection.execute(
                "DELETE FROM subscriptions "
                "WHERE session_origin = ? AND kind = ? AND target = ?",
                (session_origin, kind, target),
            )
            return cursor.rowcount > 0

    def _list_subscriptions(self, session_origin: str) -> list[tuple[str, str]]:
        with self._connect_database() as connection:
            rows = connection.execute(
                "SELECT kind, target FROM subscriptions "
                "WHERE session_origin = ? ORDER BY kind, target",
                (session_origin,),
            ).fetchall()
        return [(str(kind), str(target)) for kind, target in rows]

    def _subscription_display_items(
        self, session_origin: str
    ) -> list[tuple[str, str, str | None, str]]:
        subscriptions = self._list_subscriptions(session_origin)
        items = []
        with self._connect_database() as connection:
            for kind, target in subscriptions:
                row = connection.execute(
                    "SELECT response_zlib FROM observations "
                    "WHERE kind = ? AND target = ? "
                    "ORDER BY observed_at DESC, id DESC LIMIT 1",
                    (kind, target),
                ).fetchone()
                if row is None and kind == "station":
                    row = connection.execute(
                        "SELECT response_zlib FROM observations WHERE waqi_idx = ? "
                        "ORDER BY observed_at DESC, id DESC LIMIT 1",
                        (self._parse_waqi_idx(target),),
                    ).fetchone()

                response = {}
                if row is not None:
                    try:
                        response = json.loads(zlib.decompress(row["response_zlib"]))
                    except (json.JSONDecodeError, TypeError, UnicodeError, zlib.error):
                        logger.warning(
                            "无法读取订阅目标的本地化名称（%s %s）", kind, target
                        )
                waqi_idx = self._get_waqi_idx(response)
                if waqi_idx is None and kind == "city":
                    candidates = connection.execute(
                        "SELECT target, response_zlib FROM observations "
                        "WHERE kind = 'city' AND waqi_idx IS NOT NULL "
                        "ORDER BY observed_at DESC, id DESC"
                    )
                    for candidate in candidates:
                        try:
                            candidate_response = json.loads(
                                zlib.decompress(candidate["response_zlib"])
                            )
                        except (
                            json.JSONDecodeError,
                            TypeError,
                            UnicodeError,
                            zlib.error,
                        ):
                            continue
                        candidate_name = self._localized_target_name(
                            candidate_response, str(candidate["target"])
                        )
                        candidate_idx = self._get_waqi_idx(candidate_response)
                        if candidate_name == target and candidate_idx is not None:
                            response = candidate_response
                            waqi_idx = candidate_idx
                            break

                fallback_name = target if kind == "city" else "未知站点"
                display_name = self._localized_target_name(response, fallback_name)
                items.append(
                    (
                        kind,
                        target,
                        str(waqi_idx) if waqi_idx is not None else None,
                        display_name,
                    )
                )
        return items

    def _get_all_subscriptions(self) -> list[tuple[str, str, str]]:
        with self._connect_database() as connection:
            rows = connection.execute(
                "SELECT session_origin, kind, target FROM subscriptions "
                "ORDER BY kind, target, session_origin"
            ).fetchall()
        return [
            (str(session), str(kind), str(target)) for session, kind, target in rows
        ]

    def _target_sessions(self, kind: str, target: str) -> set[str]:
        with self._connect_database() as connection:
            return {
                row["session_origin"]
                for row in connection.execute(
                    "SELECT session_origin FROM subscriptions "
                    "WHERE kind = ? AND target = ?",
                    (kind, target),
                )
            }

    @staticmethod
    def _valid_session_origin(session_origin: str) -> bool:
        try:
            session = MessageSession.from_str(session_origin)
        except (AttributeError, TypeError, ValueError):
            return False
        return bool(
            session.platform_id and session.session_id
        ) and session.message_type in {
            MessageType.FRIEND_MESSAGE,
            MessageType.GROUP_MESSAGE,
        }

    def _latest_target_names(self) -> dict[tuple[str, str], str]:
        with self._connect_database() as connection:
            rows = connection.execute(
                "SELECT kind, target, response_zlib FROM ("
                "SELECT kind, target, response_zlib, "
                "ROW_NUMBER() OVER (PARTITION BY kind, target "
                "ORDER BY observed_at DESC, id DESC) AS row_number "
                "FROM observations) WHERE row_number = 1"
            ).fetchall()

        names: dict[tuple[str, str], str] = {}
        for row in rows:
            try:
                response = json.loads(zlib.decompress(row["response_zlib"]))
            except (json.JSONDecodeError, TypeError, UnicodeError, zlib.error):
                continue
            key = (str(row["kind"]), str(row["target"]))
            names[key] = self._localized_target_name(response, key[1])
        return names

    def _management_subscriptions(self) -> list[dict]:
        with self._connect_database() as connection:
            subscriptions = [
                dict(row)
                for row in connection.execute(
                    "SELECT session_origin, kind, target, created_at "
                    "FROM subscriptions ORDER BY created_at DESC, session_origin, "
                    "kind, target"
                )
            ]
        display_names = self._latest_target_names()
        for item in subscriptions:
            item["display_name"] = display_names.get(
                (item["kind"], item["target"]), item["target"]
            )
        return subscriptions

    def _history_targets(self, retention_days: int) -> list[dict]:
        cutoff = int(time.time()) - retention_days * 24 * 60 * 60
        with self._connect_database() as connection:
            rows = connection.execute(
                """WITH history AS (
                       SELECT id, observed_at,
                              CASE WHEN waqi_idx IS NULL THEN kind ELSE 'feed' END AS kind,
                              COALESCE(CAST(waqi_idx AS TEXT), target) AS target
                       FROM observations WHERE observed_at >= ?
                   ), grouped AS (
                       SELECT id, kind, target, observed_at,
                              COUNT(*) OVER (PARTITION BY kind, target) AS count,
                              ROW_NUMBER() OVER (PARTITION BY kind, target
                                  ORDER BY observed_at DESC, id DESC) AS row_number
                       FROM history
                   )
                   SELECT grouped.kind, grouped.target, grouped.count,
                          observations.kind AS display_kind, observations.response_zlib
                   FROM grouped JOIN observations USING (id)
                   WHERE grouped.row_number = 1
                   ORDER BY grouped.observed_at DESC, grouped.kind, grouped.target""",
                (cutoff,),
            ).fetchall()
        targets = []
        for row in rows:
            item = dict(row)
            try:
                payload = json.loads(zlib.decompress(item.pop("response_zlib")))
            except (TypeError, ValueError, zlib.error):
                payload = {}
            item["display_name"] = self._localized_target_name(payload, item["target"])
            targets.append(item)
        return targets

    def _history_records(
        self,
        kind: str,
        target: str,
        cursor: tuple[int, int] | None,
        retention_days: int,
    ) -> tuple[list[dict], dict | None]:
        cutoff = int(time.time()) - retention_days * 24 * 60 * 60
        sql = "SELECT id, observed_at, source FROM observations WHERE observed_at >= ?"
        if kind == "feed":
            sql += " AND waqi_idx = ?"
            params = (cutoff, self._parse_waqi_idx(target))
        else:
            sql += " AND waqi_idx IS NULL AND kind = ? AND target = ?"
            params = (cutoff, kind, target)
        if cursor is not None:
            sql += " AND (observed_at, id) < (?, ?)"
            params += cursor
        with self._connect_database() as connection:
            rows = connection.execute(
                sql + " ORDER BY observed_at DESC, id DESC LIMIT ?",
                (*params, HISTORY_PAGE_SIZE + 1),
            ).fetchall()
        items = [dict(row) for row in rows[:HISTORY_PAGE_SIZE]]
        next_cursor = None
        if len(rows) > HISTORY_PAGE_SIZE:
            last = items[-1]
            next_cursor = {"before_time": last["observed_at"], "before_id": last["id"]}
        return items, next_cursor

    def _history_detail(self, record_id: int, retention_days: int) -> dict | None:
        cutoff = int(time.time()) - retention_days * 24 * 60 * 60
        with self._connect_database() as connection:
            row = connection.execute(
                "SELECT id, kind, target, observed_at, source, command, response_zlib "
                "FROM observations WHERE id = ? AND observed_at >= ?",
                (record_id, cutoff),
            ).fetchone()
        if row is None:
            return None
        record = dict(row)
        record["response"] = zlib.decompress(record.pop("response_zlib")).decode(
            "utf-8"
        )
        try:
            payload = json.loads(record["response"])
        except (json.JSONDecodeError, TypeError):
            payload = {}
        record["display_name"] = self._localized_target_name(
            payload, str(record["target"])
        )
        return record

    def _save_query(self, kind: str, target: str, response: dict, command: str) -> None:
        with self._connect_database() as connection:
            self._insert_observation(
                connection, kind, target, int(time.time()), response, "query", command
            )

    def _pollutant_trends(self, waqi_idx: int, end: float) -> dict[str, list[dict]]:
        start = end - TREND_WINDOW_SECONDS
        observations = {}
        with self._connect_database() as connection:
            rows = connection.execute(
                "SELECT response_zlib FROM observations "
                "WHERE waqi_idx = ? AND source = 'subscription' AND observed_at >= ? "
                "ORDER BY observed_at DESC, id DESC",
                (waqi_idx, int(start)),
            )
            for row in rows:
                try:
                    payload = json.loads(zlib.decompress(row["response_zlib"]))
                except (TypeError, ValueError, zlib.error):
                    continue
                data = payload.get("data") if isinstance(payload, dict) else None
                if not isinstance(data, dict):
                    continue
                observed = self._card_observation_time(data)
                if observed is not None:
                    stamp = observed.timestamp()
                    if start <= stamp <= end:
                        observations.setdefault(stamp, self._pollutant_values(data))

        trends = {}
        ordered = sorted(observations.items())
        for key, _ in POLLUTANTS:
            samples = [
                (stamp, values[key]) for stamp, values in ordered if key in values
            ]
            if len(samples) < 2:
                continue
            scale = max(1, max(value for _, value in samples))
            trends[key] = [
                {
                    "left": round((stamp - start) / TREND_WINDOW_SECONDS * 100, 3),
                    "height": round(value / scale * 100, 3),
                }
                for stamp, value in samples
            ]
        return trends

    @classmethod
    def _insert_observation(
        cls,
        connection: sqlite3.Connection,
        kind: str,
        target: str,
        observed_at: int,
        response: dict,
        source: str,
        command: str | None = None,
    ) -> None:
        payload = json.dumps(response, ensure_ascii=False, separators=(",", ":"))
        connection.execute(
            "INSERT INTO observations "
            "(kind, target, observed_at, response_zlib, source, waqi_idx, command) "
            "VALUES (?, ?, ?, ?, ?, ?, ?)",
            (
                kind,
                target,
                observed_at,
                zlib.compress(payload.encode("utf-8")),
                source,
                cls._get_waqi_idx(response),
                command,
            ),
        )

    def _record_observation(
        self,
        kind: str,
        target: str,
        waqi_time: str,
        response: dict,
        retention_days: int,
    ) -> tuple[bool, float | None]:
        observed_at = int(time.time())
        with self._connect_database() as connection:
            connection.execute("BEGIN IMMEDIATE")
            previous = connection.execute(
                "SELECT id, response_zlib FROM observations "
                "WHERE kind = ? AND target = ? AND source = 'subscription' "
                "AND waqi_idx IS ? "
                "ORDER BY observed_at DESC, id DESC LIMIT 1",
                (kind, target, self._get_waqi_idx(response)),
            ).fetchone()

            previous_aqi = None
            if previous:
                try:
                    previous_response = json.loads(zlib.decompress(previous[1]))
                    previous_time = self._get_observation_time(previous_response)
                    previous_aqi = self._get_aqi(previous_response)
                except (TypeError, ValueError, zlib.error, json.JSONDecodeError):
                    previous_time = None
                    logger.warning(
                        "无法解析上一条 WAQI 记录（%s %s），将记录本次观测",
                        kind,
                        target,
                    )

                if previous_time == waqi_time:
                    connection.execute(
                        "UPDATE observations SET observed_at = ? WHERE id = ?",
                        (observed_at, previous[0]),
                    )
                    self._delete_expired_observations(connection, retention_days)
                    return False, previous_aqi

            self._insert_observation(
                connection, kind, target, observed_at, response, "subscription"
            )
            self._delete_expired_observations(connection, retention_days)
            return True, previous_aqi

    @staticmethod
    def _delete_expired_observations(
        connection: sqlite3.Connection, retention_days: int
    ) -> None:
        cutoff = int(time.time()) - retention_days * 24 * 60 * 60
        connection.execute("DELETE FROM observations WHERE observed_at < ?", (cutoff,))

    def _prune_expired_observations(self, retention_days: int) -> None:
        with self._connect_database() as connection:
            self._delete_expired_observations(connection, retention_days)

    def _restore_qq_group_scenes(self) -> None:
        for session_origin, _, _ in self._get_all_subscriptions():
            try:
                session = MessageSession.from_str(session_origin)
            except (AttributeError, ValueError):
                continue
            if session.message_type != MessageType.GROUP_MESSAGE:
                continue
            platform = self.context.get_platform_inst(session.platform_id)
            remember_scene = getattr(platform, "remember_session_scene", None)
            if remember_scene:
                remember_scene(session.session_id.rsplit("_", 1)[-1], "group")
