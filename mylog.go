package mylog

import (
	"fmt"
	"os"
	"sync"
	"time"
)

var (
	baseLogFileName string

	logChan       chan string        // 日志条目队列
	flushReq      chan chan struct{} // 请求立即 flush（fsync），收到后后台 goroutine 会 fsync 并 close(done)
	done          chan struct{}      // 后台 goroutine 退出信号
	once          sync.Once
	defaultFlush  = 200 * time.Millisecond // 默认强制落盘周期（可调整）
	flushInterval = defaultFlush
)

// Init 初始化日志（默认缓冲大小 5k 条）
func Init(logFileName string) {
	baseLogFileName = logFileName

	once.Do(func() {
		logChan = make(chan string, 5000)
		flushReq = make(chan chan struct{}, 10)
		done = make(chan struct{})
		go logWriter()
	})
}

// SetFlushInterval 可在 Init 之后或之前（Init 会用 once.Do）设置落盘周期
// 建议 >= 50ms。值越小丢失越少，但 IO 越多。
func SetFlushInterval(d time.Duration) {
	if d <= 0 {
		return
	}
	flushInterval = d
}

// Close 安全关闭：关闭 logChan，等待后台写完并退出
func Close() {
	if logChan == nil {
		return
	}
	// 关闭发送端，后台 goroutine 会把剩余条目消化完后退出
	close(logChan)
	<-done
}

// Flush 请求后台立即 fsync 并等待完成（阻塞直到 fsync 完成）
func Flush() {
	if flushReq == nil {
		return
	}
	ch := make(chan struct{})
	// 发送请求（如果队列已关闭或满则可能阻塞；用 select 避免死等）
	select {
	case flushReq <- ch:
		<-ch
	default:
		// 如果发送不到（内部goroutine可能正在关闭），还是返回
	}
}

// RecoverAndFlush 在 main goroutine 中 defer，panic 时会 flush 并重新 panic
func RecoverAndFlush() {
	if r := recover(); r != nil {
		// 尝试 flush
		Flush()
		// 重新 panic 以保留行为
		panic(r)
	}
}

// WriteLogSync 立即写入（同步），用于关键日志，保证写入并 fsync
func WriteLogSync(message string) {
	filename := getDailyLogFileName()
	_ = os.MkdirAll(getDirFromFilename(filename), 0755)
	f, err := os.OpenFile(filename, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644)
	if err != nil {
		fmt.Printf("打开日志文件（sync）失败: %v\n", err)
		return
	}
	timestamp := time.Now().Format("2006-01-02 15:04:05.000")
	entry := fmt.Sprintf("[%s] %s\n", timestamp, message)
	if _, err := f.WriteString(entry); err != nil {
		fmt.Printf("写日志（sync）失败: %v\n", err)
	}
	// 强制落盘
	if err := f.Sync(); err != nil {
		fmt.Printf("Sync 日志文件失败: %v\n", err)
	}
	f.Close()
}

// WriteLog 常规异步写
func WriteLog(message string) {
	timestamp := time.Now().Format("2006-01-02 15:04:05.000")
	entry := fmt.Sprintf("[%s] %s\n", timestamp, message)
	asyncWrite(entry)
}

func asyncWrite(entry string) {
	if logChan == nil {
		Init("default.log")
	}
	select {
	case logChan <- entry:
	default:
		// 避免阻塞：队列满则丢弃并打印警告到 stdout
		fmt.Println("日志队列已满，丢弃日志：", entry)
	}
}

// ---------- API 日志上下文（并发安全：每个请求独立上下文） ----------

type ApiLogContext struct {
	StartTime   time.Time
	RespondTime time.Time
}

func NewApiLogContext() *ApiLogContext   { return &ApiLogContext{} }
func (c *ApiLogContext) SetStartTime()   { c.StartTime = time.Now() }
func (c *ApiLogContext) SetRespondTime() { c.RespondTime = time.Now() }

func (c *ApiLogContext) WriteApiLog(
	url string,
	headers map[string]string,
	body string,
	statusCode int,
	respBody string,
) {
	if c.StartTime.IsZero() || c.RespondTime.IsZero() {
		asyncWrite("API 日志上下文 StartTime 或 RespondTime 未设置\n")
		return
	}
	headerText := ""
	for k, v := range headers {
		headerText += fmt.Sprintf("%s: %s\n", k, v)
	}
	duration := c.RespondTime.Sub(c.StartTime)

	entry := fmt.Sprintf(`
请求时间: %s
响应时间: %s
响应时长: %v
请求URL: %s
请求头:
%s请求体:
%s
----------------------------------------
响应状态码: %d
响应体:
%s

`,
		c.StartTime.Format("2006-01-02 15:04:05.000"),
		c.RespondTime.Format("2006-01-02 15:04:05.000"),
		duration,
		url,
		headerText,
		body,
		statusCode,
		respBody,
	)

	asyncWrite(entry)
}

// ---------- 内部：写文件 goroutine ----------

func logWriter() {
	defer close(done)

	var file *os.File
	var currentFile string

	ticker := time.NewTicker(flushInterval)
	defer ticker.Stop()

	// helper to open file if needed
	openFile := func(filename string) (*os.File, error) {
		_ = os.MkdirAll(getDirFromFilename(filename), 0755)
		return os.OpenFile(filename, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0644)
	}

writeLoop:
	for {
		select {
		case entry, ok := <-logChan:
			if !ok {
				// channel 已经被关闭：跳出到 drain 部分（range 会处理剩余缓冲）
				break writeLoop
			}
			filename := getDailyLogFileName()
			if filename != currentFile {
				if file != nil {
					// 在切换前先 sync 上一次文件以保证数据落盘
					_ = file.Sync()
					file.Close()
				}
				f, err := openFile(filename)
				if err != nil {
					fmt.Printf("打开日志文件失败: %v\n", err)
					// 跳过写该条日志（继续循环）
					continue
				}
				file = f
				currentFile = filename
			}

			if file != nil {
				if _, err := file.WriteString(entry); err != nil {
					fmt.Printf("写入日志失败: %v\n", err)
				}
			}
		case ch := <-flushReq:
			// 收到立即 flush 请求：sync 当前文件并返回
			if file != nil {
				if err := file.Sync(); err != nil {
					fmt.Printf("flush (fsync) 失败: %v\n", err)
				}
			}
			// notify requester
			close(ch)
		case <-ticker.C:
			// 周期性 fsync，减少丢失窗口
			if file != nil {
				if err := file.Sync(); err != nil {
					fmt.Printf("周期性 fsync 失败: %v\n", err)
				}
			}
		}
	}

	// channel 已关闭：drain 剩余日志（range 会把缓冲区内容全部读出）
	if file == nil {
		// maybe need to open file if no file opened yet but there are buffered messages
	}
	for entry := range logChan {
		filename := getDailyLogFileName()
		if filename != currentFile {
			if file != nil {
				_ = file.Sync()
				file.Close()
			}
			f, err := openFile(filename)
			if err != nil {
				fmt.Printf("打开日志文件失败（drain）: %v\n", err)
				continue
			}
			file = f
			currentFile = filename
		}
		if file != nil {
			if _, err := file.WriteString(entry); err != nil {
				fmt.Printf("写入日志失败（drain）: %v\n", err)
			}
		}
	}

	// 在完全退出前做一次 final fsync
	if file != nil {
		if err := file.Sync(); err != nil {
			fmt.Printf("最终 fsync 失败: %v\n", err)
		}
		file.Close()
	}

	// 处理可能的未完成 flush 请求（如果有人在 Close 同时发起 Flush）
	for {
		select {
		case ch := <-flushReq:
			// 已经 sync 过了，但仍要响应请求
			close(ch)
		default:
			return
		}
	}
}

// ---------- 辅助 ----------

func getDailyLogFileName() string {
	if baseLogFileName == "" {
		return "default.log"
	}
	today := time.Now().Format("2006-01-02")
	return fmt.Sprintf("%s-%s.log", baseLogFileName, today)
}

// getDirFromFilename 用于创建目录（如果文件包含路径）
func getDirFromFilename(fn string) string {
	// 简单实现：找最后一个 '/' 或 '\\'
	lastSlash := -1
	for i := len(fn) - 1; i >= 0; i-- {
		if fn[i] == '/' || fn[i] == '\\' {
			lastSlash = i
			break
		}
	}
	if lastSlash == -1 {
		return "."
	}
	return fn[:lastSlash]
}
