# 版本紀錄

發版方式：把最上面的「## 未發布」改成「## vX.Y.Z（日期）」後推送到 main，
GitHub Actions 會跑單元測試，通過後自動建立標籤 vX.Y.Z 與 Release（見 .github/workflows/release.yml）。

## v0.1.0（2026-12-16）

- 從 mbController（backend/rtspview，v1.0.12）與 camrtc（pkg/rtspview）抽出的獨立套件，module 路徑改為 `github.com/ka1hung/rtspview`。
- 以 mbController 版為基準：含 F4（Annex-B 原樣塞包改走位元流重組）、F5（起始/結束位元同設的單包 FU 解碼前剝皮）與 NVR 回放突發整流（`Snapshot.Paced`）。
- 併入 camrtc 的 README、內建播放頁（`web/`、`assets.go`）、single-view 範例，以及 Serve 握手、backoff、gopcache、registry、sdpclean 測試。
- 註解內的現場 IP 改為泛稱。
