# ETF监控终端 · 安卓独立版 (Android Standalone App)

纯手机本机 4G/5G/Wi-Fi 流量直连，**零云服务器、无需电脑开机、中国内地免梯子**，数据全部自动留存在手机本地 SQLite 数据库中。

## 一、免安装 Android Studio：2 分钟云端编译获取 APK（推荐）

由于 GitHub 权限限制，自动化流水线文件不能由外部工具直接写入 `.github/workflows/`，已为你准备好一键启用脚本：

1. 在电脑端项目目录拉取最新代码：
   ```powershell
   git pull
   ```
2. 双击 **`android\一键开启云端打包.bat`**（或在终端把 `android/github-workflow-build-apk.yml` 复制到 `.github/workflows/build-android-apk.yml` 并 `git push`）。
3. 推送后 GitHub Actions 会自动在云端安装 JDK 17 + Gradle 8.7、内置离线 ECharts 5 并编译 APK（约 2 分钟）。
4. 完成后直接打开仓库的 **Releases**（`https://github.com/zb1005/make-t/releases`）或 **Actions -> Build Android APK** 下载 **`ETF-Monitor-Android.apk`** 装到安卓手机即可，桌面图标为 **「ETF监控终端」**。

## 二、核心能力

* **无跨域原生直连引擎 (`NativeBridge.kt`)**：原生 Android `HttpURLConnection` 异步线程池直连腾讯、新浪、东财、上交所、深交所接口（原生支持 GBK 解码与 Gzip 压缩），彻底绕开浏览器跨域限制。
* **手机本地 SQLite 自动留存 (`LocalStoreDb.kt`)**：自动持久化保存三大指数近 2 年日线、9 只国家队 ETF 日线、上交所近 25 日份额、深交所每日快照、官方季报总份额锚点以及自选池配置，越用越全、不重复拉取。
* **离线内置 ECharts 5**：编译时直接将 `echarts.min.js` 打入 APK 内置资源，在内地 4G/5G 弱网下也能瞬间渲染图表。
* **安卓原生看盘体验**：内置安卓系统中文 **TTS 语音播报**、系统**通知栏弹窗 + 震动**、**屏幕常亮开关（☀️）**，横竖屏切换不刷新重载。
* **双核心模块底部一键切换**：
  * **⚡ 盘中异动雷达**：2s/5s 多标的同图叠加 + 急拉/急跌/高位滞涨/破均线高信号警报 + 可自选 **VOL / MACD（红柱缩头琥珀高亮）/ RSI / KDJ / VWAP%** 副图 + 五档盘口与美/韩/港外围条。
  * **📊 国家队水位**：9 大控盘宽基实时放量雷达 + 三大指数联动走势 + 官方季报与日频增量留存。
