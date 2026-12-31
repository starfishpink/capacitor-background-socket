# capacitor-background-socket

[English](README.md) | **简体中文**

给 Capacitor 应用解决一个具体而烦人的问题：**App 切到后台，WebSocket 就断。** Android 会冻结 WebView 的 JS（定时器、心跳、重连循环），连接因此饿死、消息延迟或丢失。本插件把连接搬进原生前台服务（OkHttp），JS 侧保持同一套 socket 语义；Web 端回退到浏览器原生 `WebSocket`，API 完全一致，两端都带重连退避、离线队列和类型化事件。

## 状态（先看这里）

| 层 | 状态 |
| --- | --- |
| TypeScript API、`SocketEngine`（状态机、退避+抖动、离线队列）、Web 回退 | **已实现并有单元测试** —— Node 22 下 `npm test` 跑 19 条用例，不需要真机 |
| Android 原生层（`android/src/main/.../*.kt`、manifest、gradle） | **代码已写但尚未编译、未上真机验证** —— 本仓库生成环境里没有 Android SDK。上架前需要先跑 `./gradlew :capacitor-background-socket:assembleDebug` 修掉可能的编译问题 |

生产项目别在 Android 那一行变成"真机已验证"之前依赖 `0.1.0`。

## 使用方法

```ts
import { BackgroundSocket } from 'capacitor-background-socket';

BackgroundSocket.addListener('stateChange', (change) => console.log(change.state, change.reason, change.attempt));
BackgroundSocket.addListener('message', (message) => console.log(message.id, message.data, message.receivedAt));
BackgroundSocket.addListener('error', (error) => console.warn(error.message));

await BackgroundSocket.connect({
  url: 'wss://chat.example.com/ws',
  headers: { Authorization: 'Bearer …' },        // 仅 Android；浏览器不允许自定义 WS 头
  heartbeatIntervalMs: 30000,                    // Android：OkHttp 协议层 ping
  reconnect: { initialDelayMs: 1000, maxDelayMs: 30000, multiplier: 2, jitter: 0.2, maxAttempts: 0 },
  maxQueueSize: 200,
  notification: { title: '已连接', text: '保持聊天在线', channelId: 'chat_socket' },
});

const result = await BackgroundSocket.send({ data: JSON.stringify({ type: 'ping' }) });
// 离线时 -> { sent: false, queued: true, queueSize: 1, dropped: false }

await BackgroundSocket.disconnect();
```

可选参数、事件字段、重连契约、Android 注意事项与英文版一致，见 [README.md](README.md)。

## 零配置说明

宿主 App 不需要手改 `AndroidManifest.xml`：插件自带的 manifest 已声明 `BackgroundSocketService`（`foregroundServiceType="dataSync"`）以及 `INTERNET` / `FOREGROUND_SERVICE` / `FOREGROUND_SERVICE_DATA_SYNC` / `POST_NOTIFICATIONS` 权限，Android manifest merger 会自动合并。Android 13+ 若希望常驻通知可见，需要 App 侧申请通知权限。Android 12+ 不允许从后台启动前台服务，请在可见的 Activity 中调用 `connect()`。

## 开发

```bash
npm install
npm run build      # tsc -> dist/
npm test           # 构建 + 19 条 node:test 用例
```

路线图：Android 编译与真机验证（后台 5 分钟、100 条积压消息按序送达）、iOS 实现、二进制帧。

## License

[MIT](LICENSE) © 2026 starfishpink
