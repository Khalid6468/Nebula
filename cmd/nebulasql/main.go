package main

import (
	"bufio"
	"flag"
	"fmt"
	"os"
	"strings"

	"github.com/Khalid6468/nebulastore/internal/engine"
	"github.com/Khalid6468/nebulastore/internal/observe"
)

func main() {
	data := flag.String("data", "./data", "server data root (contains multiple databases)")
	pool := flag.Int("pool", 128, "buffer pool size (pages)")
	flag.Parse()

	srv, err := engine.OpenServer(*data, *pool)
	if err != nil {
		fmt.Fprintf(os.Stderr, "open: %v\n", err)
		os.Exit(1)
	}
	defer srv.Close()

	fmt.Printf("NebulaStore SQL — data root %s, database %s\n", *data, srv.CurrentName)
	fmt.Println("Commands: SHOW … BUFFER POOL/PAGE/BTREE/WAL/CHECKPOINT/TRACE, SET trace_level, EXPLAIN; .trace; .quit")
	sc := bufio.NewScanner(os.Stdin)
	var buf strings.Builder
	for {
		if buf.Len() == 0 {
			fmt.Print(prompt(srv))
		} else {
			fmt.Print("         -> ")
		}
		if !sc.Scan() {
			break
		}
		line := sc.Text()
		if buf.Len() == 0 {
			trim := strings.TrimSpace(line)
			if trim == ".quit" || trim == ".exit" {
				break
			}
			if handled, err := handleDot(srv, trim); handled {
				if err != nil {
					fmt.Fprintf(os.Stderr, "ERROR: %v\n", err)
				}
				continue
			}
		}
		buf.WriteString(line)
		buf.WriteByte(' ')
		if !strings.Contains(line, ";") {
			continue
		}
		sql := strings.TrimSpace(buf.String())
		buf.Reset()
		res, err := srv.Exec(sql)
		if err != nil {
			fmt.Fprintf(os.Stderr, "ERROR: %v\n", err)
			continue
		}
		printResult(res)
	}
}

func prompt(srv *engine.Server) string {
	lvl := srv.Obs.Level()
	if lvl == observe.LevelOff {
		return fmt.Sprintf("nebula:%s> ", srv.CurrentName)
	}
	return fmt.Sprintf("nebula:%s[trace=%s]> ", srv.CurrentName, lvl)
}

func handleDot(srv *engine.Server, line string) (bool, error) {
	if !strings.HasPrefix(line, ".") {
		return false, nil
	}
	parts := strings.Fields(line)
	if len(parts) == 0 {
		return true, nil
	}
	switch parts[0] {
	case ".trace":
		if len(parts) < 2 {
			return true, fmt.Errorf("usage: .trace on|off|logical|storage|all")
		}
		arg := strings.ToLower(parts[1])
		switch arg {
		case "on":
			arg = "storage"
		case "off":
			arg = "off"
		}
		_, err := srv.Exec(fmt.Sprintf("SET trace_level = %s;", arg))
		if err != nil {
			return true, err
		}
		fmt.Printf("trace_level = %s\n", srv.Obs.Level())
		return true, nil
	default:
		return true, fmt.Errorf("unknown command %q", parts[0])
	}
}

func printResult(res *engine.Result) {
	if len(res.Columns) > 0 {
		fmt.Println(strings.Join(res.Columns, " | "))
		fmt.Println(strings.Repeat("-", 40))
		for _, row := range res.Rows {
			parts := make([]string, len(row))
			for i, v := range row {
				parts[i] = v.String()
			}
			fmt.Println(strings.Join(parts, " | "))
		}
	}
	if res.Message != "" {
		fmt.Println(res.Message)
	}
}
