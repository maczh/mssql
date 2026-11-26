package mssql

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	caches "github.com/go-gorm/caches/v4"
	"github.com/knadh/koanf"
	"github.com/knadh/koanf/parsers/yaml"
	"github.com/knadh/koanf/providers/rawbytes"
	"github.com/sadlil/gologger"
	"gorm.io/driver/sqlserver"
	"gorm.io/gorm"
)

// pingTimeout 是单次健康探测的超时时间, 避免网络半开时 Ping 长时间阻塞。
const pingTimeout = 5 * time.Second

// errMultiNeedName 是多库模式调用方未指定库名的参数错误, 属于使用错误, 不应触发重连。
var errMultiNeedName = errors.New("multi get connection must specify a database name")

// mssqlClient 是 MGIN 的 Microsoft SQL Server 插件, 基于 GORM v2 (gorm.io/driver/sqlserver)。
// 支持单连接与多连接(multidb)两种模式, 并提供连接池、Debug、二级缓存(内存/Redis)能力。
//
// 并发约定:
//   - mu 保护 mssql / mssqls / multi / conf / confData / conns 的读写;
//   - 已发布的 map 与 slice 视为只读, 重新初始化时整体替换指针, 不在原 map/slice 上原地修改,
//     因此持有旧快照的 goroutine 不会与 Init/Close 发生 concurrent map read/write;
//   - 耗时的 Ping 一律在锁外执行。
type mssqlClient struct {
	mu          sync.RWMutex
	reconnectMu sync.Mutex // 串行化重建, 避免故障时大量并发请求同时重建连接池
	mssql       *gorm.DB
	mssqls      map[string]*gorm.DB
	multi       bool
	conf        *koanf.Koanf
	confData    []byte
	conns       []string
}

// MsSQL 是提供给 MGIN 注册的全局插件实例: app.MGin.UsePlugin("mssql", mssql.MsSQL)
var MsSQL = &mssqlClient{}

var logger = gologger.GetLogger()

// Init 使用配置中心下发的 yml 原文(与 maczh/nats、maczh/mysql 的 Init([]byte) 签名保持一致)初始化连接。
// 配置约定(均位于 go.data 下, 同时兼容平铺与嵌套两种写法):
//   - go.data.mssql 或 go.data.mssql.dsn   单连接 DSN
//   - go.data.mssql_multidb / go.data.mssql.multidb   是否多库
//   - go.data.mssql_dbNames / go.data.mssql.dbNames   多库连接名, 逗号分隔
//   - go.data.mssql_<name> / go.data.mssql.<name>.dsn 各库 DSN
//   - go.data.mssql_debug / go.data.mssql.debug       是否开启 GORM Debug
//   - go.data.mssql_pool.* / go.data.mssql.pool.*     连接池参数
//
// Init 采用"先建候选连接, 成功后整体替换"的方式: 配置解析失败或所有连接都建立失败时保留旧连接,
// 不会把正在服务的连接清空。
func (m *mssqlClient) Init(mssqlConfigData []byte) {
	defer func() {
		if r := recover(); r != nil {
			logger.Error(fmt.Sprintf("mssql init panic recovered: %v", r))
		}
	}()
	if len(mssqlConfigData) == 0 {
		return
	}
	candidate, err := buildClient(mssqlConfigData)
	if err != nil {
		logger.Error(err.Error())
		return
	}
	m.reconnectMu.Lock()
	defer m.reconnectMu.Unlock()
	oldSingle, oldMulti, oldIsMulti := m.swap(candidate)
	closeConnections(oldSingle, oldMulti, oldIsMulti)
}

// swap 在写锁保护下整体替换连接状态, 返回被替换掉的旧状态供锁外关闭。
func (m *mssqlClient) swap(candidate *mssqlClient) (*gorm.DB, map[string]*gorm.DB, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	oldSingle, oldMulti, oldIsMulti := m.mssql, m.mssqls, m.multi
	m.mssql, m.mssqls, m.multi = candidate.mssql, candidate.mssqls, candidate.multi
	m.conf, m.confData, m.conns = candidate.conf, candidate.confData, candidate.conns
	return oldSingle, oldMulti, oldIsMulti
}

// buildClient 根据配置新建一组连接, 失败时返回 error 且不触碰正在使用的连接。
func buildClient(mssqlConfigData []byte) (*mssqlClient, error) {
	conf := koanf.New(".")
	if err := conf.Load(rawbytes.Provider(mssqlConfigData), yaml.Parser()); err != nil {
		return nil, fmt.Errorf("MSSQL配置格式解析错误: %w", err)
	}

	configSnapshot := append([]byte(nil), mssqlConfigData...)
	c := &mssqlClient{conf: conf, confData: configSnapshot}
	// Any failure after opening one or more pools must release every pool owned by
	// this candidate. The candidate is not published yet, so callers cannot clean
	// it up after a panic in configuration/debug setup.
	defer func() {
		if r := recover(); r != nil {
			closeConnections(c.mssql, c.mssqls, c.multi)
			panic(r)
		}
	}()
	c.multi = cfgBool(conf, "go.data.mssql.multidb", "go.data.mssql_multidb")

	if c.multi {
		c.mssqls = make(map[string]*gorm.DB)
		c.conns = make([]string, 0)
		for _, dbName := range strings.Split(cfgString(conf, "go.data.mssql.dbNames", "go.data.mssql_dbNames"), ",") {
			dbName = strings.TrimSpace(dbName)
			if dbName == "" {
				continue
			}
			dsn := cfgString(conf, "go.data.mssql."+dbName+".dsn", "go.data.mssql_"+dbName)
			if dsn == "" {
				continue
			}
			conn, err := gorm.Open(sqlserver.Open(dsn), &gorm.Config{})
			if err != nil || conn == nil {
				// gorm.Open 在自动 Ping 失败时仍会返回非 nil 的 *gorm.DB, 需显式关闭底层连接池。
				closeConnections(conn, nil, false)
				logger.Error(dbName + " mssql connection error:" + errText(err))
				continue
			}
			c.mssqls[dbName] = conn
			c.conns = append(c.conns, dbName)
		}
		if len(c.mssqls) == 0 {
			return nil, errors.New("mssql connection error: no multidb connection established")
		}
	} else {
		dsn := cfgString(conf, "go.data.mssql.dsn", "go.data.mssql")
		if dsn == "" {
			return nil, errors.New("mssql connection error: dsn is empty")
		}
		conn, err := gorm.Open(sqlserver.Open(dsn), &gorm.Config{})
		if err != nil || conn == nil {
			// gorm.Open 在自动 Ping 失败时仍会返回非 nil 的 *gorm.DB, 需显式关闭底层连接池。
			closeConnections(conn, nil, false)
			return nil, errors.New("mssql connection error:" + errText(err))
		}
		c.mssql = conn
	}

	if cfgBool(conf, "go.data.mssql.debug", "go.data.mssql_debug") {
		if c.multi {
			for k := range c.mssqls {
				c.mssqls[k] = c.mssqls[k].Debug()
			}
		} else {
			c.mssql = c.mssql.Debug()
		}
	}

	applyPool(c, conf)
	return c, nil
}

// applyPool 设置连接池参数。
func applyPool(c *mssqlClient, conf *koanf.Koanf) {
	max := cfgInt(conf, "go.data.mssql.pool.max", "go.data.mssql_pool.max")
	if max <= 1 {
		return
	}
	if max < 10 {
		max = 10
	}
	idle := cfgInt(conf, "go.data.mssql.pool.total", "go.data.mssql_pool.total")
	if idle == 0 || idle < max {
		idle = 5 * max
	}
	idleTimeout := cfgInt(conf, "go.data.mssql.pool.timeout", "go.data.mssql_pool.timeout")
	if idleTimeout == 0 {
		idleTimeout = 60
	}
	lifetime := cfgInt(conf,
		"go.data.mssql.pool.lifeTime", "go.data.mssql.pool.life",
		"go.data.mssql_pool.lifeTime", "go.data.mssql_pool.life")
	if lifetime == 0 {
		lifetime = 60
	}

	tune := func(db *gorm.DB) {
		if db == nil {
			return
		}
		sqldb, err := db.DB()
		if err != nil || sqldb == nil {
			logger.Error("mssql connection pool error:" + errText(err))
			return
		}
		sqldb.SetConnMaxIdleTime(time.Duration(idleTimeout) * time.Second)
		sqldb.SetMaxIdleConns(idle)
		sqldb.SetMaxOpenConns(max)
		sqldb.SetConnMaxLifetime(time.Duration(lifetime) * time.Minute)
	}
	if c.multi {
		for k := range c.mssqls {
			tune(c.mssqls[k])
		}
		return
	}
	tune(c.mssql)
}

// Close 关闭所有连接并释放资源, 可安全重复调用。
func (m *mssqlClient) Close() {
	defer func() {
		if r := recover(); r != nil {
			logger.Error(fmt.Sprintf("mssql close panic recovered: %v", r))
		}
	}()
	m.reconnectMu.Lock()
	defer m.reconnectMu.Unlock()
	m.mu.Lock()
	single, multi, isMulti := m.mssql, m.mssqls, m.multi
	m.mssql, m.mssqls, m.conns = nil, nil, nil
	m.multi, m.conf, m.confData = false, nil, nil
	m.mu.Unlock()
	closeConnections(single, multi, isMulti)
}

// closeConnections 关闭一批连接, 对所有 nil 情况免疫。
func closeConnections(single *gorm.DB, multi map[string]*gorm.DB, isMulti bool) {
	closeDB := func(conn *gorm.DB) {
		if conn == nil {
			return
		}
		if sqldb, err := conn.DB(); err == nil && sqldb != nil {
			_ = sqldb.Close()
		}
	}
	if isMulti {
		for _, conn := range multi {
			closeDB(conn)
		}
		return
	}
	closeDB(single)
}

// Check 实现 MGIN 插件健康检查接口, 失败时自动尝试重建连接。
// 探测在锁外进行, 不会因为某个库网络卡住而阻塞其他 GetConnection 调用。
func (m *mssqlClient) Check() (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("mssql check panic recovered: %v", r)
			logger.Error(err.Error())
		}
	}()

	failed := m.probe()
	if failed == nil {
		return nil
	}

	logger.Error("mssql health check failed, reconnecting: " + failed.Error())
	if e := m.reconnect(); e != nil {
		logger.Error(e.Error())
		return e
	}
	if e := m.probe(); e != nil {
		return fmt.Errorf("mssql health check failed after reconnect: %w", e)
	}
	return nil
}

// probe 探测当前全部连接, 探测在锁外进行。
func (m *mssqlClient) probe() error {
	m.mu.RLock()
	single, multi, isMulti := m.mssql, m.mssqls, m.multi
	names := make([]string, 0, len(multi))
	if isMulti {
		for k := range multi {
			names = append(names, k)
		}
	}
	m.mu.RUnlock()

	if isMulti {
		if len(names) == 0 {
			return errors.New("no multidb connection")
		}
		for _, k := range names {
			if e := pingDB(multi[k]); e != nil {
				return fmt.Errorf("%s mssql connection error: %w", k, e)
			}
		}
		return nil
	}
	if e := pingDB(single); e != nil {
		return fmt.Errorf("mssql connection error: %w", e)
	}
	return nil
}

// reconnect 用最近一次成功解析的配置重建连接。
// 重建过程由 reconnectMu 串行化; 若其他 goroutine 已经恢复了连接则直接返回, 避免重复建池。
func (m *mssqlClient) reconnect() error {
	m.reconnectMu.Lock()
	defer m.reconnectMu.Unlock()

	if m.probe() == nil {
		return nil
	}
	m.mu.RLock()
	data := m.confData
	m.mu.RUnlock()
	if len(data) == 0 {
		return errors.New("mssql connection error: no config to reconnect")
	}
	candidate, err := buildClient(data)
	if err != nil {
		return err
	}
	oldSingle, oldMulti, oldIsMulti := m.swap(candidate)
	closeConnections(oldSingle, oldMulti, oldIsMulti)
	return nil
}

// GetConnection 获取一个 GORM 连接。
//   - 不传参: 单连接模式返回默认连接; 多连接模式必须传库名。
//   - 传一个库名: 返回对应连接(多连接或单连接均可)。
//
// 返回前会做一次健康探测; 探测失败时自动重建连接并重试一次, 仍然失败才返回 error。
// 保证返回 (nil, error) 或 (非 nil, nil), 调用方解引用前仍需按 Go 惯例判断 error。
func (m *mssqlClient) GetConnection(dbName ...string) (db *gorm.DB, err error) {
	defer func() {
		if r := recover(); r != nil {
			db, err = nil, fmt.Errorf("mssql get connection panic recovered: %v", r)
			logger.Error(err.Error())
		}
	}()

	if len(dbName) > 1 {
		return nil, errors.New("Multidb can only get one connection")
	}
	name := ""
	if len(dbName) == 1 {
		name = strings.TrimSpace(dbName[0])
	}

	db, err = m.snapshot(name)
	if errors.Is(err, errMultiNeedName) {
		return nil, err
	}
	if err == nil && pingDB(db) == nil {
		return db, nil
	}
	if err == nil {
		err = errors.New("mssql connection ping failed")
	}

	logger.Error("mssql connection unhealthy, reconnecting: " + err.Error())
	if rerr := m.reconnect(); rerr != nil {
		return nil, rerr
	}

	db, err = m.snapshot(name)
	if err != nil {
		return nil, err
	}
	if db == nil {
		return nil, errors.New("mssql connection error")
	}
	if perr := pingDB(db); perr != nil {
		return nil, fmt.Errorf("mssql connection error: %w", perr)
	}
	return db, nil
}

// snapshot 在读锁下取出当前连接, 返回的 *gorm.DB 之后在锁外使用。
func (m *mssqlClient) snapshot(name string) (*gorm.DB, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.multi {
		if name == "" {
			return nil, errMultiNeedName
		}
		conn := m.mssqls[name]
		if conn == nil {
			return nil, errors.New(name + " mssql connection not found or failed")
		}
		return conn, nil
	}
	return m.mssql, nil
}

// pingDB 使用带超时的 PingContext 探测连接, 对 nil 连接返回 error 而非 panic。
func pingDB(db *gorm.DB) error {
	if db == nil {
		return errors.New("mssql connection is nil")
	}
	sqldb, err := db.DB()
	if err != nil {
		return err
	}
	if sqldb == nil {
		return errors.New("mssql connection is nil")
	}
	ctx, cancel := context.WithTimeout(context.Background(), pingTimeout)
	defer cancel()
	return sqldb.PingContext(ctx)
}

// IsMultiDB 是否多库模式。
func (m *mssqlClient) IsMultiDB() bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.multi
}

// ListConnNames 返回已注册的连接名(多库模式)。返回副本, 调用方修改不影响内部状态。
func (m *mssqlClient) ListConnNames() []string {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return append([]string(nil), m.conns...)
}

// UseCache 启用 GORM 查询缓存。
//   - 若配置了 go.data.mssql_cache_redis (redis 地址 host:port), 使用 Redis 二级缓存;
//   - 否则使用进程内内存缓存(go-gorm/caches 的 Easer 模式)。
//
// 返回是否成功启用。
// func (m *mssqlClient) UseCache() bool {
// 	if m.conf == nil {
// 		return false
// 	}
// 	if !m.conf.Bool("go.data.mssql.cache") {
// 		return false
// 	}
// 	redisAddr := m.conf.String("go.data.mssql_cache_redis")
// 	if redisAddr != "" {
// 		rdb := redis.NewClient(&redis.Options{Addr: redisAddr})
// 		return m.UseCacheWithRedis(rdb)
// 	}
// 	cachesPlugin := &caches.Caches{
// 		Conf: &caches.Config{
// 			Easer: true,
// 		},
// 	}
// 	if m.multi {
// 		for k := range m.mssqls {
// 			m.mssqls[k].Use(cachesPlugin)
// 		}
// 	} else {
// 		m.mssql.Use(cachesPlugin)
// 	}
// 	return true
// }

// UseCacheWithRedis 使用外部传入的 redis 客户端(如 MGIN redis 插件或自建)作为 GORM 查询缓存。
// 连接尚未建立时返回 false, 不会对 nil 的 *gorm.DB 调用方法。
func (m *mssqlClient) UseCacheWithRedis(cache *caches.Caches) (ok bool) {
	defer func() {
		if r := recover(); r != nil {
			logger.Error(fmt.Sprintf("mssql use cache panic recovered: %v", r))
			ok = false
		}
	}()
	if cache == nil {
		return false
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	if m.multi {
		if len(m.mssqls) == 0 {
			return false
		}
		applied := false
		for k := range m.mssqls {
			if m.mssqls[k] != nil {
				if err := m.mssqls[k].Use(cache); err == nil {
					applied = true
				}
			}
		}
		return applied
	}
	if m.mssql == nil {
		return false
	}
	return m.mssql.Use(cache) == nil
}

// cfgString 依次尝试多个 key, 返回第一个非空字符串值, 用于同时兼容平铺/嵌套两种配置写法。
func cfgString(conf *koanf.Koanf, keys ...string) string {
	for _, k := range keys {
		if v := conf.String(k); v != "" {
			return v
		}
	}
	return ""
}

// cfgInt 依次尝试多个 key, 返回第一个非 0 的整数值。
func cfgInt(conf *koanf.Koanf, keys ...string) int {
	for _, k := range keys {
		if v := conf.Int(k); v != 0 {
			return v
		}
	}
	return 0
}

// cfgBool 任一 key 为 true 即返回 true。
func cfgBool(conf *koanf.Koanf, keys ...string) bool {
	for _, k := range keys {
		if conf.Bool(k) {
			return true
		}
	}
	return false
}

// errText 安全地把 error 转成字符串, err 为 nil 时给出占位信息。
func errText(err error) string {
	if err == nil {
		return "unknown error"
	}
	return err.Error()
}
