# N4 雙路徑與 Heartbeat 寬限期

適用於同一台 Linux 節點上的 SMF 與 UPF。每邊有兩張預先配置的 N4 專用介面。SMF 用獨立的 Unix socket 聯絡兩端的路由代理，管理指令不經過故障的 N4 網路。只有代理需要變更所在 Pod 的路由。代理只會用 `ip route replace` 更新一條指定的 IPv4 /32，沒有建立、刪除或重啟網卡的功能。

## 功能開關

在 SMF 設定的 `configuration.pfcp` 下加入選項。以下數值用於實驗，請依延遲和故障容忍目標調整。

```yaml
configuration:
  pfcp:
    nodeID: 10.206.0.2
    listenAddr: 10.206.0.2
    externalAddr: 10.206.0.2
    heartbeatInterval: 1s
    retransTimeout: 200ms
    pathGracePeriod: 2s
    pathAgentDir: /run/n4
    pathPeers:
      - 10.206.0.8
```

- 省略三個 `path*` 欄位會維持原有流程。只設 `pathGracePeriod` 時，所有 UPF 都使用寬限期，不執行路由操作。
- 啟用切換時必須一起指定代理目錄及 UPF 固定 IPv4 清單。只有解析到清單中位址的 UPF 使用寬限期與切換，其他 UPF 沿用原流程。
- 寬限期從發出第一筆 Heartbeat 開始，包含 PFCP 交易層的重傳。交易先逾時且時間仍足夠時，SMF 繼續發送 Heartbeat。寬限期可設 100ms 到 2m。若短於一次完整交易，截止時會取消尚未完成的交易。
- 進入等待後，SMF 在第一個重傳間隔或半個寬限期取較早者探測備援。正常回覆會結束等待。程序取消、錯誤回覆和對端重啟各依既有處理流程，只有逾時或網路不可達才觸發切換。
- 啟用路由切換的 UPF 需要支援在 Association Setup 前回答 Heartbeat。SMF 冷啟動、重新建立關聯和備機接手時都可選擇可用路徑。日常切換成功時不傳送新的 Association Setup。
- 寬限期不是恢復時間上限。還須計入偵測前的 Heartbeat 間隔、到期後的探測與路由變更（最多 4.5 秒）、切換後的一筆 Heartbeat（最多一個寬限期）及必要時的回復路由時間（最多 3 秒）。

## 同節點部署範例

先在實驗環境配置兩個相互獨立的 Multus 網路，保留原有 `eth0`、`net1` 與 N3、N6、SBI。以下地址要確定未與現有路由重疊。

| 介面 | SMF | UPF |
|---|---|---|
| lo 固定 PFCP 位址 | 10.206.0.2/32 | 10.206.0.8/32 |
| net2 路徑 A | 10.202.0.2/24 | 10.202.0.8/24 |
| net3 路徑 B | 10.203.0.2/24 | 10.203.0.8/24 |

SMF 的 UPF 節點位址與 UPF 的 PFCP 監聽、通告位址須使用表中的固定端點。若使用 FQDN，需穩定解析至該固定端點。只在新部署建立 Session 前完成位址遷移。不要對仍持有舊 IP 的存量 Session 直接套用此範例。

從此 repository 根目錄編譯 `go build -o n4-route-agent ./cmd/n4-route-agent`。兩個 Pod 各放一個代理，使用含 iproute2 與 iputils-ping 的 Linux 映像。代理需要 NET_ADMIN 及執行 ICMP 探測的權限，網路須允許兩條路徑上的 ICMP 和 UDP/8805。SMF 程序不需 NET_ADMIN。

兩個 Pod 須在同一個節點，將同一個專屬 hostPath 目錄掛載到 `/run/n4`。只允許代理及受信任的 SMF 存取，例如用相同非 root 群組、目錄模式 2770、socket 模式 0660。SMF 端可唯讀掛載目錄。不要把目錄分享給其他工作負載。每組端點各使用一對 socket，檔名都以 **UPF 固定 IP** 開頭。只允許目前的單一 SMF owner 發出切換指令。

SMF Pod 的 init container 設定初始路由，每次建立 Pod 執行一次。

```sh
ip addr replace 10.206.0.2/32 dev lo
ip route replace 10.206.0.8/32 via 10.202.0.8 dev net2 src 10.206.0.2
```

SMF Pod 的 sidecar 啟動命令如下。

```sh
n4-route-agent -socket /run/n4/10.206.0.8.smf.sock \
  -local 10.206.0.2 -peer 10.206.0.8 -via-a 10.202.0.8 -via-b 10.203.0.8
```

UPF Pod 的 init container 設定回程。

```sh
ip addr replace 10.206.0.8/32 dev lo
ip route replace 10.206.0.2/32 via 10.202.0.2 dev net2 src 10.206.0.8
```

UPF Pod 的 sidecar 啟動命令如下。

```sh
n4-route-agent -socket /run/n4/10.206.0.8.upf.sock \
  -local 10.206.0.8 -peer 10.206.0.2 -via-a 10.202.0.2 -via-b 10.203.0.2
```

## 故障處理與限制

1. 代理讀取核心路由判斷目前使用的路徑，從 SMF 經候選介面 ping 對端的同網段位址。只憑 ICMP 無法證明 PFCP 可用。
2. 期限內仍未收到有效回應時，若備援可達，先切 UPF 回程，再切 SMF 去程。兩次更新無法跨 Pod 原子完成，短暫非對稱路由、封包遺失仍可能發生。
3. SMF 以原端點送一筆新的 PFCP Heartbeat，沿用原本的 Recovery Time Stamp 檢查。切換成功後留在新路徑，下一次故障才嘗試另一條路。介面修好後可直接作為備援。
4. 任一端更新失敗或驗證逾時會嘗試還原先前存在的受管路由。若路由原本就已消失、代理中斷或舊網卡仍不可用，無法保證回復成功。查詢代理狀態逾時時，SMF 在剩餘期限內重讀一次。選路逾時後先查目前路由，只有與目標一致才視為寫入成功。
5. 受管路徑暫時都不可達時保留原關聯，暫停新增或修改 Session，後續 Heartbeat 繼續探測。相同的 Recovery Time Stamp 可解除暫停，較舊的回應不能解除暫停。對端回覆較新的時間戳會觸發既有重啟處理。暫時失聯沒有自動釋放期限，維運仍須處理永久失聯。
6. 啟用 `SMF_HA_RESTORE_UPF` 的執行中還原流程若發現未提交、無法編碼或含無法安全還原線上配額的 URR，僅對該筆 PDU Session 執行釋放，不重新授予配額。啟動前檢查和結果不明的交易仍沿用原有保護。
7. 此功能沒有重播未決 Session 交易，也不處理既有 Session 的遠端規則一致性。真實部署需在故障期間另驗證原 SEID 的規則修改、用量回報、UE 資料流與 Session 身分。單機兩橋無法涵蓋整台節點失效或跨節點接手。

## 測試

```sh
go test ./...
bash test/n4-netns.sh
```

第二項需 Linux、可用的 user/network namespaces、iproute2、iputils-ping、tc netem、nsenter 及 Go。腳本在隔離的網路命名空間建立兩對 veth，啟動兩個代理與測試用 PFCP 對端，依序測試三次介面中斷、介面正常但封包全丟、雙路徑失效。檢查 Association generation、固定 SEID 的 Session Modification 回覆以及介面數量。對端只驗證 PFCP 訊息，未套用 gtp5g 規則。
