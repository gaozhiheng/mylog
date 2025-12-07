package main

import (
	"fmt"
	"time"

	"mylog"
)

func main() {
	// 可选：设置更短的落盘周期（谨慎）
	mylog.SetFlushInterval(200 * time.Millisecond)

	mylog.Init("logs/myapp.log")
	// 在 main 开头放一个 panic 保护，panic 时会尽力 flush
	defer mylog.RecoverAndFlush()
	// 程序正常退出前，调用 Close 来安全退出日志系统
	defer mylog.Close()

	mylog.WriteLog("程序启动（异步）")

	// 示例：写一个关键日志，不希望丢失
	mylog.WriteLogSync("重要：用户交易已创建，ID=12345")

	// API 日志示例（并发安全）
	ctx := mylog.NewApiLogContext()
	ctx.SetStartTime()
	// 模拟网络调用
	time.Sleep(50 * time.Millisecond)
	ctx.SetRespondTime()
	ctx.WriteApiLog("https://api.example.com", map[string]string{"Auth": "tok"}, `{"a":1}`, 200, `{"ok":true}`)

	// 大量日志测试
	for i := 0; i < 2000; i++ {
		mylog.WriteLog(fmt.Sprintf("日志行 %d", i))
	}

	// 如果想确保某个时间点全部落盘，可以调用 Flush()（阻塞直至完成）
	mylog.Flush()

	fmt.Println("main 结束")
}
