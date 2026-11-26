package mssql

import (
	"sync"
	"testing"

	caches "github.com/go-gorm/caches/v4"
	"github.com/knadh/koanf"
	"github.com/knadh/koanf/parsers/yaml"
	"github.com/knadh/koanf/providers/rawbytes"
	"gorm.io/gorm"
)

// 零值/未初始化状态的任何公开方法都必须返回 error 而不是 panic。
// 这是回归测试: 旧实现在 mssql==nil 时会在 Debug()/Use()/DB() 上解引用空指针。
func TestZeroClientDoesNotPanic(t *testing.T) {
	c := &mssqlClient{}

	if _, err := c.GetConnection(); err == nil {
		t.Fatal("GetConnection() on zero client should fail")
	}
	if _, err := c.GetConnection("db1"); err == nil {
		t.Fatal("GetConnection(db1) on zero client should fail")
	}
	if err := c.Check(); err == nil {
		t.Fatal("Check() on zero client should fail")
	}
	_ = c.IsMultiDB()
	_ = c.ListConnNames()
	c.Close()

	if c.UseCacheWithRedis(nil) {
		t.Fatal("UseCacheWithRedis(nil) should be false")
	}
	if c.UseCacheWithRedis(&caches.Caches{Conf: &caches.Config{Easer: true}}) {
		t.Fatal("UseCacheWithRedis on zero client should be false")
	}

	// 空配置与非法 yaml 都不能 panic
	c.Init(nil)
	c.Init([]byte("not: [valid yaml"))
	c.Init([]byte("go:\n  data:\n    mssql: ''\n"))
}

func TestCloseDisablesReconnect(t *testing.T) {
	c := &mssqlClient{confData: []byte("stale config"), conf: koanf.New("."), mssql: nil}
	c.Close()
	if _, err := c.GetConnection(); err == nil {
		t.Fatal("closed client must not resurrect a connection from stale config")
	}
	if err := c.Check(); err == nil {
		t.Fatal("closed client health check must remain failed until Init")
	}
}

// 多库模式下 map 中存在 nil 值/空 map 时不能 panic, 必须返回 error。
func TestMultiDBNilConnDoesNotPanic(t *testing.T) {
	c := &mssqlClient{
		multi:  true,
		mssqls: map[string]*gorm.DB{"db1": nil},
		conns:  []string{"db1"},
	}
	if _, err := c.GetConnection("db1"); err == nil {
		t.Fatal("nil multidb connection should return error")
	}

	empty := &mssqlClient{multi: true, mssqls: map[string]*gorm.DB{}}
	if _, err := empty.GetConnection("db1"); err == nil {
		t.Fatal("empty multidb should return error")
	}
	if _, err := empty.GetConnection(); err == nil {
		t.Fatal("multidb without name should return error")
	}
	if _, err := empty.GetConnection("a", "b"); err == nil {
		t.Fatal("multidb with two names should return error")
	}
	if c.UseCacheWithRedis(&caches.Caches{Conf: &caches.Config{Easer: true}}) {
		t.Fatal("multidb with only nil connections should not report cache success")
	}
}

// ListConnNames 必须返回副本, 调用方修改不能污染内部状态。
func TestListConnNamesReturnsCopy(t *testing.T) {
	c := &mssqlClient{conns: []string{"db1", "db2"}}
	got := c.ListConnNames()
	got[0] = "hacked"
	if c.conns[0] != "db1" {
		t.Fatal("ListConnNames returned the internal slice")
	}
}

// 配置解析需同时兼容平铺(go.data.mssql_*)与嵌套(go.data.mssql.*)两种写法。
func TestConfigHelpersCompat(t *testing.T) {
	flat := []byte(`
go:
  data:
    mssql: "sqlserver://u:p@h:1433?database=d"
    mssql_debug: true
    mssql_pool:
      max: 20
      life: 30
`)
	nested := []byte(`
go:
  data:
    mssql:
      dsn: "sqlserver://u:p@h:1433?database=d"
      debug: true
      pool:
        max: 20
        lifeTime: 30
`)

	for name, raw := range map[string][]byte{"flat": flat, "nested": nested} {
		conf := koanf.New(".")
		if err := conf.Load(rawbytes.Provider(raw), yaml.Parser()); err != nil {
			t.Fatalf("%s: load config: %v", name, err)
		}
		if dsn := cfgString(conf, "go.data.mssql.dsn", "go.data.mssql"); dsn == "" {
			t.Fatalf("%s: dsn not resolved", name)
		}
		if !cfgBool(conf, "go.data.mssql.debug", "go.data.mssql_debug") {
			t.Fatalf("%s: debug not resolved", name)
		}
		if max := cfgInt(conf, "go.data.mssql.pool.max", "go.data.mssql_pool.max"); max != 20 {
			t.Fatalf("%s: pool.max = %d, want 20", name, max)
		}
		if life := cfgInt(conf, "go.data.mssql.pool.lifeTime", "go.data.mssql.pool.life", "go.data.mssql_pool.lifeTime", "go.data.mssql_pool.life"); life != 30 {
			t.Fatalf("%s: pool.life = %d, want 30", name, life)
		}
	}
}

// 并发调用公开方法(含会重建连接的方法)不允许 panic / data race; 配合 -race 运行。
func TestConcurrentPublicMethods(t *testing.T) {
	c := &mssqlClient{}
	var wg sync.WaitGroup
	for i := 0; i < 64; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			for j := 0; j < 50; j++ {
				switch i % 8 {
				case 0:
					_, _ = c.GetConnection()
				case 1:
					_, _ = c.GetConnection("db1")
				case 2:
					_ = c.Check()
				case 3:
					c.Close()
				case 4:
					_ = c.IsMultiDB()
				case 5:
					_ = c.ListConnNames()
				case 6:
					_ = c.UseCacheWithRedis(nil)
				case 7:
					c.Init([]byte("go:\n  data:\n    mssql: ''\n"))
				}
			}
		}(i)
	}
	wg.Wait()
}
