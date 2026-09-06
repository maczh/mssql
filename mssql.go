package mssql

import (
	"errors"
	"strings"
	"time"

	caches "github.com/go-gorm/caches/v4"
	"github.com/knadh/koanf"
	"github.com/knadh/koanf/parsers/yaml"
	"github.com/knadh/koanf/providers/rawbytes"
	"github.com/sadlil/gologger"
	"gorm.io/driver/sqlserver"
	"gorm.io/gorm"
)

// mssqlClient 是 MGIN 的 Microsoft SQL Server 插件, 基于 GORM v2 (gorm.io/driver/sqlserver)。
// 支持单连接与多连接(multidb)两种模式, 并提供连接池、Debug、二级缓存(内存/Redis)能力。
type mssqlClient struct {
	mssql    *gorm.DB
	mssqls   map[string]*gorm.DB
	multi    bool
	conf     *koanf.Koanf
	confData []byte
	conns    []string
}

// mssqlClient 是提供给 MGIN 注册的全局插件实例: app.MGin.UsePlugin("mssql", mssql.mssqlClient)
var MsSQL = &mssqlClient{}

var logger = gologger.GetLogger()

// Init 使用配置中心下发的 yml 原文(与 maczh/nats、maczh/mysql 的 Init([]byte) 签名保持一致)初始化连接。
// 配置约定(均位于 go.data.mssql* 下):
//   - go.data.mssql            单连接 DSN, 例如 sqlserver://user:pass@host:1433?database=db&encrypt=disable
//   - go.data.mssql.multidb    true 时启用多库模式
//   - go.data.mssql.dbNames    多库模式下逗号分隔的连接名, 对应 go.data.mssql.<name> 各 DSN
//   - go.data.mssql.debug      是否开启 GORM Debug(打印 SQL)
//   - go.data.mssql.pool.*     连接池参数
func (m *mssqlClient) Init(mssqlConfigData []byte) {
	if mssqlConfigData != nil && len(mssqlConfigData) > 0 {
		m.confData = mssqlConfigData
		m.conf = koanf.New(".")
		err := m.conf.Load(rawbytes.Provider(mssqlConfigData), yaml.Parser())
		if err != nil {
			logger.Error("MSSQL配置格式解析错误:" + err.Error())
			m.conf = nil
			return
		}
		m.multi = false
		if m.conf.Exists("go.data.mssql.multidb") && m.conf.Bool("go.data.mssql.multidb") {
			m.multi = true
			m.mssqls = make(map[string]*gorm.DB)
			m.conns = make([]string, 0)
			dbNames := strings.Split(m.conf.String("go.data.mssql.dbNames"), ",")
			for _, dbName := range dbNames {
				if dbName != "" && m.conf.String("go.data.mssql."+dbName+".dsn") != "" {
					conn, err := gorm.Open(sqlserver.Open(m.conf.String("go.data.mssql."+dbName+".dsn")), &gorm.Config{})
					if err != nil {
						logger.Error(dbName + " mssql connection error:" + err.Error())
						continue
					}
					m.mssqls[dbName] = conn
					m.conns = append(m.conns, dbName)
				}
			}
		} else {
			m.mssql, err = gorm.Open(sqlserver.Open(m.conf.String("go.data.mssql.dsn")), &gorm.Config{})
			if err != nil {
				logger.Error("mssql connection error:" + err.Error())
				return
			}
		}
		if m.mssql == nil && !m.multi {
			logger.Error("mssql connection error")
			return
		}
		if m.conf.Bool("go.data.mssql.debug") {
			if m.multi {
				for k := range m.mssqls {
					m.mssqls[k] = m.mssqls[k].Debug()
				}
			} else {
				m.mssql = m.mssql.Debug()
			}
		}
		if m.conf.Int("go.data.mssql.pool.max") > 1 {
			max := m.conf.Int("go.data.mssql.pool.max")
			if max < 10 {
				max = 10
			}
			idle := m.conf.Int("go.data.mssql.pool.total")
			if idle == 0 || idle < max {
				idle = 5 * max
			}
			idleTimeout := m.conf.Int("go.data.mssql.pool.timeout")
			if idleTimeout == 0 {
				idleTimeout = 60
			}
			lifetime := m.conf.Int("go.data.mssql.pool.lifeTime")
			if lifetime == 0 {
				lifetime = 60
			}
			if !m.multi {
				if m.mssql != nil {
					if sqldb, err := m.mssql.DB(); err == nil && sqldb != nil {
						sqldb.SetConnMaxIdleTime(time.Duration(idleTimeout) * time.Second)
						sqldb.SetMaxIdleConns(idle)
						sqldb.SetMaxOpenConns(max)
						sqldb.SetConnMaxLifetime(time.Duration(lifetime) * time.Minute)
					}
				}
			} else {
				for k := range m.mssqls {
					if sqldb, err := m.mssqls[k].DB(); err == nil && sqldb != nil {
						sqldb.SetConnMaxIdleTime(time.Duration(idleTimeout) * time.Second)
						sqldb.SetMaxIdleConns(idle)
						sqldb.SetMaxOpenConns(max)
						sqldb.SetConnMaxLifetime(time.Duration(lifetime) * time.Minute)
					}
				}
			}
		}
	}
}

// Close 关闭所有连接并释放资源。
func (m *mssqlClient) Close() {
	if m.multi {
		for k := range m.mssqls {
			if conn := m.mssqls[k]; conn != nil {
				if sqldb, err := conn.DB(); err == nil && sqldb != nil {
					sqldb.Close()
				}
			}
			delete(m.mssqls, k)
		}
	} else {
		if m.mssql != nil {
			if sqldb, err := m.mssql.DB(); err == nil && sqldb != nil {
				sqldb.Close()
			}
			m.mssql = nil
		}
	}
}

// mssqlsCheck 多库模式下的健康检查与自动重连。
func mssqlsCheck(m *mssqlClient) error {
	if !m.multi {
		return errors.New("Not multi mssql connections setting")
	}
	if len(m.mssqls) == 0 {
		m.Init(m.confData)
		if len(m.mssqls) == 0 {
			return errors.New("mssql connection error")
		}
	}
	for k := range m.mssqls {
		sqldb, err := m.mssqls[k].DB()
		if err != nil || sqldb == nil {
			m.Close()
			m.Init(m.confData)
			if len(m.mssqls) == 0 {
				return errors.New("mssql connection error")
			}
			continue
		}
		err = sqldb.Ping()
		if err != nil {
			m.Close()
			m.Init(m.confData)
			if len(m.mssqls) == 0 {
				return errors.New("mssql connection error")
			}
		}
	}
	return nil
}

// mssqlCheck 单连接模式下的健康检查与自动重连, 返回可用的 *gorm.DB。
func mssqlCheck(m *mssqlClient) (*gorm.DB, error) {
	if m.mssql == nil {
		m.Init(m.confData)
		if m.mssql == nil {
			return nil, errors.New("mssql connection error")
		}
	}
	sqldb, err := m.mssql.DB()
	if err != nil || sqldb == nil {
		m.Close()
		m.Init(m.confData)
		if m.mssql == nil {
			return nil, errors.New("mssql connection error")
		}
		sqldb, err = m.mssql.DB()
		if err != nil || sqldb == nil {
			return nil, errors.New("mssql connection error")
		}
	}
	err = sqldb.Ping()
	if err != nil {
		m.Close()
		m.Init(m.confData)
		if m.mssql == nil {
			return nil, errors.New("mssql connection error")
		}
	}
	return m.mssql, nil
}

// Check 实现 MGIN 插件健康检查接口, 失败时自动尝试重建连接。
func (m *mssqlClient) Check() error {
	var err error
	if m.multi {
		err = mssqlsCheck(m)
		if err != nil {
			logger.Error(err.Error())
		}
	} else {
		_, err = mssqlCheck(m)
		if err != nil {
			logger.Error(err.Error())
		}
	}
	return err
}

// GetConnection 获取一个 GORM 连接。
//   - 不传参: 单连接模式返回默认连接; 多连接模式必须传库名。
//   - 传一个库名: 返回对应连接(多连接或单连接均可)。
func (m *mssqlClient) GetConnection(dbName ...string) (*gorm.DB, error) {
	if len(dbName) == 0 {
		if m.multi {
			return nil, errors.New("multi get connection must specify a database name")
		}
		return mssqlCheck(m)
	}
	if len(dbName) > 1 {
		return nil, errors.New("Multidb can only get one connection")
	}
	if !m.multi {
		return mssqlCheck(m)
	}
	conn := m.mssqls[dbName[0]]
	if conn == nil {
		return nil, errors.New(dbName[0] + " mssql connection not found or failed")
	}
	return conn, nil
}

// IsMultiDB 是否多库模式。
func (m *mssqlClient) IsMultiDB() bool {
	return m.multi
}

// ListConnNames 返回已注册的连接名(多库模式)。
func (m *mssqlClient) ListConnNames() []string {
	return m.conns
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
func (m *mssqlClient) UseCacheWithRedis(cache *caches.Caches) bool {
	if cache == nil {
		return false
	}
	cachesPlugin := cache
	if m.multi {
		for k := range m.mssqls {
			m.mssqls[k].Use(cachesPlugin)
		}
	} else {
		m.mssql.Use(cachesPlugin)
	}
	return true
}
