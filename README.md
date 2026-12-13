# Redelivery Lab

消費者已經落庫，但發送端沒收到 ACK。再送同一筆「列印」事件，會多產生一筆工作嗎？

```sh
python -m redelivery demo --consumer naive
python -m redelivery demo --consumer idempotent
```

第一個命令得到 `effects: [0, 1, 2]`，退出碼 1；第二個得到 `[0, 1, 1]`，退出碼 0。兩次都是真實的 loopback HTTP 和暫存 SQLite：**提交第一筆交易後，服務端故意關閉連線，不回 ACK**。差異在於第二個消費者對事件 ID 有唯一約束。範例不會連線印表機或訊息佇列。

## 測自己的消費者

在可丟棄的本機測試服務提供兩個端點，再執行 `python -m redelivery probe http://127.0.0.1:8080`。這個命令真的會送出兩筆請求。

- `POST /events`：兩次收到完全相同的 JSON（`event_id`、`action: "print.test"`）和 `Idempotency-Key`。首次應回 2xx 或在寫入後中斷；重送可回 2xx 或 409。
- `GET /effects/<event_id>`：從實際業務效果讀取本次事件已寫入的筆數，例如 `{"count":1}`；不要用 HTTP 呼叫計數器代替。查詢要能看見剛完成的寫入。

每次探測使用新的 UUID，確認起點是零，看到第一次寫入才重送。結果只適用於這次循序重送，不代表所有故障下都只會執行一次。退出碼：0＝一次效果；1＝觀察到重複效果；2＝輸入、傳輸或觀測不足。只接受 loopback，不跟隨轉址。

**執行條件：** Python 3.11+，無第三方套件。測試：`python -m unittest discover -s tests -v`。

## 效果延遲可見時，用限時觀測

```sh
python -m redelivery demo --consumer naive --visibility-delay 0.08 --observe-seconds 0.3
python -m redelivery demo --consumer idempotent --visibility-delay 0.08 --observe-seconds 0.3
python -m redelivery probe http://127.0.0.1:8080 --observe-seconds 2
```

前兩個命令仍會分別觀察到 `[0, 1, 2]`（退出 1）和 `[0, 1, 1]`（退出 0）。SQLite 已經提交，但觀測端暫時不呈現新列，用來重現延遲可見的讀取模型；不是拿請求數假裝業務效果。

這次選擇限時觀測，是因為「重送後立刻讀到一筆」可能漏掉稍後才可見的重複效果。第一次投遞後等待指定視窗，**確認第一筆寫入才重送**；第二次投遞後，即使看到一筆也會繼續觀測整個視窗，看到第二筆就提早判定重複。輪詢間隔最多 50 ms，視窗結束再查詢一次，避免漏掉最後一個輪詢間隔。首次寫入在最後查詢仍不可見、查詢失敗或計數倒退都退出 2；首次逾時不重送。

兩個時間選項都接受 0–60 的有限秒數；未指定 `--observe-seconds` 時保留原本的立即觀測。視窗不含 POST 的傳輸等待及最後一次查詢；兩者各有最多 3 秒的 socket timeout，視窗內查詢則以剩餘秒數限制 timeout。這是輪詢與 socket 等待期限，不是整個程序的硬即時截止。`one_effect` 表示這次觀測期間只看見一筆，之後的寫入及短於輪詢間隔的變化不在結果內。實際 HTTP／SQLite 測試涵蓋延遲去重、延遲重複及逾時；另驗證首次逾時只發一筆 POST，以及最後一個輪詢間隔的重複效果會被抓到。

## 同時重送：先查再寫也可能寫出兩筆

```sh
python -m redelivery race-demo --consumer check-then-write
python -m redelivery race-demo --consumer idempotent
```

兩個命令使用真實多執行緒 loopback HTTP 與 SQLite，結果分別為 `effects: [0, 2]`（退出 1）及 `[0, 1]`（退出 0）。這次選擇併發投遞，是因為循序測試通過仍可能漏掉「兩個處理者同時查到不存在」的競態。示範中的 check-then-write 在查詢後設 barrier，讓兩個處理者都確認零筆才寫入；idempotent 則靠交易內的唯一約束，不靠程序鎖。

測自己的測試服務可執行 `python -m redelivery race-probe http://127.0.0.1:8080`，會同時送出兩個完全相同的事件與 Idempotency-Key。端點契約和 loopback 限制同前；兩個請求都應回 2xx 或 409，完成後必須立即查到業務效果。沒有可見效果、傳輸失敗或非預期狀態都退出 2。此模式不遺失 ACK、不輪詢延遲效果，也不自動重試；它與循序／延遲觀測是獨立情境。測試涵蓋真實列數、同時進入兩個 worker、相同 payload／key，以及無效果不能算通過。

## 程序重啟後，去重紀錄還在嗎？

```sh
python -m redelivery restart-demo --consumer naive
python -m redelivery restart-demo --consumer idempotent
```

此模式先啟動一個真正的子程序，寫入後遺失 ACK，停止並等待它結束，再啟動第二個子程序，對**同一份 SQLite** 重送完全相同的事件。兩個 worker 各自首次投遞都會遺失 ACK；以 HTTP 的實際效果計數及程序停止後重新開啟資料庫的列數判斷，不把 ACK 當效果。

預期 naive 的 `effects` 為 `[0, 1, 2]`、`persisted_counts` 為 `[1, 2]`、退出 1；idempotent 則為 `[0, 1, 1]`、`[1, 1]`、退出 0。報告另列兩次程序 PID 與重啟次數。選擇這項改進，是為了把「記憶體內去重」與「程序結束後仍有唯一約束」區分開；既有服務與資料不會被重啟或刪除，全部程序及暫存資料庫都由本次 demo 建立。

worker 啟動等候上限 5 秒。關閉時只終止本 demo 擁有的子程序，等待最多 3 秒，必要時再強制結束並回收。啟動失敗、寫入不可見或持久化列數不一致都退出 2。測試包含真實 HTTP／SQLite／子程序，以及 worker 在啟動前退出時會回報失敗並完成回收。

## 去重與業務效果分開提交，會在哪裡丟失或重複？

```sh
python -m redelivery transaction-demo --strategy marker-first
python -m redelivery transaction-demo --strategy effect-first
python -m redelivery transaction-demo --strategy atomic
```

選擇交易崩潰窗口，是因為「有去重表」仍不足以說明效果是否會丟失。這個獨立 SQLite 情境啟動真正 worker，在指定提交點以 exit 17 結束程序，再用另一個 worker 重送相同事件；每次程序結束後重新開啟資料庫，直接查 inbox／effects 的持久化列數。

- marker-first：去重標記先提交、效果尚未寫入就崩潰；重送被標記擋下，effects `[0, 0, 0]`、lost_effect，退出 1。
- effect-first：效果先提交、標記尚未寫入就崩潰；重送再次寫入，effects `[0, 1, 2]`、duplicate_effects，退出 1。
- atomic：標記與效果在同一交易提交後崩潰；重送看到標記，effects `[0, 1, 1]`、one_effect，退出 0。

報告另列 markers 與 worker_exits（預期 `[17, 0]`）。不預期的程序退出或 5 秒 worker 逾時都退出 2，不當成注入成功。本情境不啟動 HTTP，也不連訊息服務；只使用本次建立的暫存資料庫，與既有循序、併發及 HTTP 重啟範例分開。它驗證指定提交點，不涵蓋斷電或所有並行故障。測試包含三種真實程序／SQLite 結果及未預期退出、逾時不能通過。

### 如果在提交前就中斷？

```sh
python -m redelivery transaction-demo --strategy atomic --before-commit
```

兩筆 INSERT 都執行後、COMMIT 前直接結束子程序。重開資料庫時兩張表都應為 0 筆，重送後才各有 1 筆；報告中的 `effects` 與 `markers` 都應為 `[0, 0, 1]`（初始、崩潰後、重送後）。若有任何資料列在重送前已持久化，範例退出 2，不宣告已驗證回滾。不加旗標仍測提交後中斷，此時兩張表的列數皆為 `[0, 1, 1]`。

## 分辨真正重送與事件 ID 誤用

```sh
python -m redelivery payload-demo
```

範例用同一個事件 ID 依序提交「印 1 份」、「印 1 份」和「印 2 份」。SQLite 寫入的判定依序是 `inserted`、`replayed`、`payload_mismatch`，查回的任務列數是 `[0, 1, 1, 1]`，原本的 `{"copies":1}` 不變。相同 ID 的比對採原始位元組，不會把含不同空白的 JSON 視為相同。這是獨立的 SQLite 範例，不改變原本 HTTP 示範的行為，也不呼叫印表機。

### 不同內容同時使用同一個事件 ID

```sh
python -m redelivery payload-demo --concurrent
```

兩個執行緒以獨立 SQLite 連線同時起跑，分別提交「印 1 份」與「印 2 份」。哪個先寫入不固定；報告依提交清單排列，不代表交易先後。預期各有一筆 `inserted` 和 `payload_mismatch`，再以另一個連線查得 `effects` 為 `[0, 1]`，且 `stored_payload` 必須與勝出者一致。只使用本次建立的暫存資料庫，不呼叫 HTTP、訊息服務或印表機。

### 相同內容同時重送

```sh
python -m redelivery payload-demo --concurrent --same-payload
```

兩個提交者改送完全相同的 `{"copies":1}`。預期一筆 `inserted`、一筆 `replayed`，不應有內容衝突；另開 SQLite 連線仍只查到一筆，`effects` 為 `[0, 1]`。此選項需搭配 `--concurrent`；不加時仍示範不同內容的衝突。這個範例驗證兩次提交，不代表已覆蓋所有併發或崩潰情境。

### 內容相同不代表是同一事件

```sh
python -m redelivery payload-demo --concurrent --different-event-ids
```

這次仍提交兩份相同的 `{"copies":1}`，但事件 ID 分別是 `print-1`、`print-2`。兩者都應為 `inserted`；另開 SQLite 連線查到兩個 ID 各一筆，`effects` 為 `[0, 2]`、判定 `two_effects`，此情境退出 0。兩筆是必要業務效果，不是重複寫入。此選項與 `--same-payload` 互斥；後者專門示範相同 ID 的重送。

### 程序重啟後，同一 ID 仍不能換內容

```sh
python -m redelivery payload-demo --restart
```

第一個程序用固定事件 ID 寫入合成內容 `{"copies":1}` 後結束；第二個程序打開同一個暫存 SQLite 檔案，改送 `{"copies":2}` 後結束。兩次都由控制程序重新開啟資料庫核對筆數與內容。預期 `inserted`、`payload_mismatch`，列數 `[0, 1, 1]`，兩次讀回都保留原始位元組；這表示範例通過（退出 0）。任一子程序失敗或逾時屬於無法驗證（退出 2），不會誤算為內容衝突。此模式不啟動 HTTP 服務，也不與 `--concurrent` 混用。

### 拒絕不同內容後，真正重送仍可通過

```sh
python -m redelivery payload-demo --restart --confirm-original-replay
```

第三個獨立程序用原本的事件 ID 與原始位元組再次投遞。預期依序為 `inserted`、`payload_mismatch`、`replayed`；控制程序重新開啟 SQLite 驗證三次讀回都是原始內容、列數為 `[0, 1, 1, 1]`。不加 `--confirm-original-replay` 時，仍執行原本的兩程序情境。

### 落盤了，卻沒有收到回報

```sh
python -m redelivery payload-demo --restart --lose-first-ack
```

第一個程序完成 SQLite 提交後，故意以退出碼 17 結束、不輸出回報。控制程序重新開啟資料庫確認寫入，另外兩個程序分別送出不同內容與原始內容。決策為 `ack_unavailable`、`payload_mismatch`、`replayed`，三次讀回的內容仍是原始內容，列數維持 `[0, 1, 1, 1]`。`--lose-first-ack` 需要 `--restart`，並包含兩種重送，不必另加 `--confirm-original-replay`。未預期的退出不會被拿來當作已提交的證據。

### 回報遺失後，同時收到兩種重送

```sh
python -m redelivery payload-demo --restart --lose-first-ack --race-replays
```

第一個子程序照舊先提交，不回報就退出。接著兩個執行緒同步起跑，各開 SQLite 連線，一個送原始內容、一個送不同內容；沒有假定哪筆先完成。`replay_decisions` 按內容類型標出 `replayed` 與 `payload_mismatch`。父程序在空庫、首次落盤後、兩種重送都結束後才獨立讀取，故 `effects` 預期為 `[0, 1, 1]`，不是兩筆重送之間的暫態計數。未加 `--race-replays` 時仍為依序重送。

### 並行時不誤擋新事件

```sh
python -m redelivery payload-demo --restart --lose-first-ack --race-replays --with-new-event
```

三個 SQLite 連線同步起跑：同 ID 原文重送、同 ID 不同內容、不同 ID 但內容相同的新事件。只有新 ID 應為 `inserted`。`effects` 應為 `[0, 1, 2]`，`persisted_jobs` 須剛好是 `print-1` 與 `print-2` 各一筆且都保留原文。只有回報和完整資料表讀回一致才退出 0。

加上 `--replay-new-event`，同一批次也送出兩份新事件：

```sh
python -m redelivery payload-demo --restart --lose-first-ack --race-replays --with-new-event --replay-new-event
```

`new_event.decisions` 依嘗試順序回報，兩筆必須恰好一個 `inserted`、一個 `replayed`，不指定誰先獲得寫入鎖。完整資料表仍必須只有兩個 ID 各一列，`effects` 不變。

在前述並行範例加上 --conflict-new-event，可用不同內容競爭新 ID。兩筆回報須各有一次 inserted 與 payload_mismatch；attempted_payloads 對應回報順序，SQLite 僅保留 inserted 那一筆的內容。

加上 `--verify-post-race`，每個 ID 的兩種內容都會分別由新程序重送。舊 ID 的結果在 `post_race_replays`，新 ID 的結果在 `new_event.post_race_replays`。每次重送後都重讀整張表，比對筆數和內容；`effects` 仍只記錄並行階段。

    python -m redelivery payload-demo --restart --lose-first-ack --race-replays --with-new-event --replay-new-event --conflict-new-event --verify-post-race

新 ID 的兩份內容都有可能先寫入。若 `changed` 先寫入，重送它應得到 `replayed`，而 `original` 應得到 `payload_mismatch`。判斷依據是實際寫入的位元組，不是送出順序。

## 接下來
重送只改 JSON 空白的內容，驗證重啟後仍按原始位元組判定衝突，且兩列資料不變。

設計動機：[Apache RocketMQ 的消費重試與逾時](https://rocketmq.apache.org/docs/featureBehavior/10consumerretrypolicy/)。這裡測的是可獨立重現的投遞語意，首版不需要 RocketMQ broker。
