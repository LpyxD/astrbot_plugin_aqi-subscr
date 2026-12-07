# AstrBot IQAir Subscription Plugin

通过 WAQI 查询空气质量，并在 QQ 官方机器人（`qq_official`）私聊和群聊接收订阅提醒。

## 配置

在 AstrBot WebUI 的插件详情页打开「空气质量管理 → 设置」，填写 WAQI API Key 和 AQI 推送阈值。阈值默认是 **10**，接受非负整数。只修改阈值时，API Key 可以留空。插件配置还提供轮询间隔和历史保留天数，默认每 15 分钟轮询一次，保留 7 天。

## 命令

| 命令 | 用途 |
| --- | --- |
| `/aqi chengdu` 或 `/aqi 成都` | 查询城市空气质量 |
| `/aqi @1450` | 按 ID 查询监测站空气质量 |
| `/aqi search chengdu` | 按关键词搜索站点 |
| `/aqi geo 30.6 104.0` | 查询经纬度附近匹配的站点 |
| `/aqi map 31.0 103.7 30.0 104.4` | 按北、西、南、东的顺序输入矩形边界，查询范围内的站点 |
| `/aqi sub city chengdu` | 在当前会话订阅城市 |
| `/aqi sub station 1450` | 在当前会话订阅监测站 |
| `/aqi unsub city chengdu` | 取消当前会话的城市订阅 |
| `/aqi unsub station 1450` | 取消当前会话的监测站订阅 |
| `/aqi list` | 查看当前会话的订阅 |

城市和站点查询以纯文本显示本地化名称、AQI、英文等级、观测时间、污染物 AQI 子指数以及 Feed 返回的机构名称原文。关键词、坐标和范围查询显示站点总数、每行一个「ID 站点名称」，末尾提供查询和订阅用法。

## 订阅与历史

- 每次轮询对相同订阅目标只请求一次。WAQI 的 `data.time` 变化时保存一条新观测。观测时间相同时只更新本地 `observed_at`。
- 对同一订阅目标，只有新观测与上一条观测的 AQI 差值绝对值**严格大于**阈值时才发送纯文本提醒。例如，阈值为 10 时，AQI 从 80 到 90 只记入历史，从 80 到 91 会推送。首次观测或缺少可比 AQI 时只记录。
- SQLite 保存订阅和压缩后的完整 WAQI 响应，路径为 `data/plugin_data/astrbot_plugin_iqair-subscr/subscriptions.sqlite3`。历史按 `observed_at` 清理，管理页按 WAQI `data.idx` 归组。例如，`chengdu`、`成都` 和 `@1450` 返回相同站点时，记录会归入同一组。搜索和地图等结果按查询条件归组。
- 在「空气质量管理」可以取消活跃订阅，并按目标、记录时间逐层浏览完整原始响应。

## TODO

- [ ] 恢复城市和站点查询的图片回复。已保留 AstrBot 默认文转图服务的调用、HTML 模板，以及按同一站点轮询记录绘制 24 小时趋势的逻辑。模板布局参考 [World Air Quality Index 小组件的 `%details` 示例](https://aqicn.org/faq/2015-07-28/air-quality-widget-new-improved-feed/)。
- [ ] 数据库手动删除记录功能。
