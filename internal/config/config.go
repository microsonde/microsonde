package config

import (
	"errors"
	"fmt"
	"log/slog"
	"reflect"
	"strings"
	"time"

	"github.com/go-playground/validator/v10"
	"github.com/go-viper/mapstructure/v2"
	"github.com/knadh/koanf/providers/env/v2"
	"github.com/knadh/koanf/providers/posflag"
	"github.com/knadh/koanf/v2"
	"github.com/nats-io/nats.go"
	"github.com/spf13/pflag"
)

const (
	envPrefix = "MICROSONDE_"

	SQLiteDB   DBDriver = "sqlite"
	PostgresDB DBDriver = "postgres"
)

type (
	DBDriver string

	APIConfig struct {
		DBClient       DBClient       `koanf:"dbclient"`
		Logging        Logging        `koanf:"logging"`
		HttpServer     HttpServer     `koanf:"httpserver"`
		NatsClient     NatsClient     `koanf:"natsclient"`
		AlertPublisher AsyncPublisher `koanf:"alertpublisher"`
	}

	AlertConfig struct {
		Logging               Logging               `koanf:"logging"`
		Nats                  NatsClient            `koanf:"nats"`
		AlertConsumer         StreamConsumer        `koanf:"alertconsumer"`
		NotificationConsumer  StreamConsumer        `koanf:"notificationconsumer"`
		NotificationPublisher AsyncPublisher        `koanf:"notificationpublisher"`
		NotificationChannels  []NotificationChannel `koanf:"notificationchannels"`
	}

	HttpServer struct {
		Address         string        `koanf:"address"`
		ShutdownTimeout time.Duration `koanf:"shutdowntimeout"`
		ReadTimeout     time.Duration `koanf:"readtimeout"`
		WriteTimeout    time.Duration `koanf:"writetimeout"`
		IdleTimeout     time.Duration `koanf:"idletimeout"`
	}

	DBClient struct {
		Driver          DBDriver      `koanf:"driver"`
		Dsn             string        `koanf:"dsn"`
		MaxOpenConns    int           `koanf:"maxopenconns"`
		MaxIdleConns    int           `koanf:"maxidleconns"`
		ConnMaxLifetime time.Duration `koanf:"connmaxlifetime"`
	}

	NatsClient struct {
		Url string `koanf:"url"`
	}

	Logging struct {
		Level slog.Level `koanf:"level"`
	}

	AsyncPublisher struct {
		SubjectPrefix   string        `koanf:"subjectprefix"`
		ShutdownTimeout time.Duration `koanf:"shutdowntimeout"`
	}

	StreamConsumer struct {
		SubjectPrefix   string        `koanf:"subjectprefix"`
		StreamName      string        `koanf:"streamname"`
		HandlingTimeout time.Duration `koanf:"handlingtimeout"`
		DrainTimeout    time.Duration `koanf:"draintimeout"`
	}

	NotificationChannel struct {
		Enabled bool          `koanf:"enabled"`
		Name    string        `koanf:"name"`
		Timeout time.Duration `koanf:"timeout"`
	}
)

func (e *DBDriver) UnmarshalText(text []byte) error {
	val := DBDriver(strings.ToLower(string(text)))
	switch val {
	case SQLiteDB, PostgresDB:
		*e = val

		return nil
	default:
		return fmt.Errorf("invalid DB driver: %q", text)
	}
}

func LoadAlert(args []string) (*AlertConfig, error) {
	f := pflag.NewFlagSet("config", pflag.ContinueOnError)
	f.String("logging-level", "info", "Log level (debug, info, warn, error)")
	f.String("nats-url", nats.DefaultURL, "NATS URL")
	f.String("notificationpublisher-subjectprefix", "microsonde", "Notification publisher subject prefix")
	f.Duration("notificationpublisher-shutdowntimeout", 10*time.Second, "Notification publisher shutdown timeout")
	f.String("notificationconsumer-subjectprefix", "microsonde", "Notification consumer subject prefix")
	f.Duration("notificationconsumer-handlingtimeout", 10*time.Second, "Notification consumer handling timeout")
	f.Duration("notificationconsumer-draintimeout", 30*time.Second, "Notification consumer drain timeout")
	f.String("alertconsumer-streamname", "MICROSONDE_ALERT", "Alert consumer stream name")
	f.String("alertconsumer-subjectprefix", "microsonde", "Alert consumer subject prefix")

	return load[AlertConfig](args, f)
}

func LoadAPI(args []string) (*APIConfig, error) {
	f := pflag.NewFlagSet("config", pflag.ContinueOnError)
	f.String("logging-level", "info", "Log level (debug, info, warn, error)")
	f.String("natsclient-url", nats.DefaultURL, "NATS clieantURL")
	f.String("httpserver-address", ":9119", "HTTP server listen address")
	f.Duration("httpserver-shutdowntimeout", 30*time.Second, "HTTP server shutdown timeout")
	f.Duration("httpserver-readtimeout", 5*time.Second, "HTTP server read timeout")
	f.Duration("httpserver-writetimeout", 10*time.Second, "HTTP server write timeout")
	f.Duration("httpserver-idletimeout", 60*time.Second, "HTTP server idle timeout")
	f.String("dbclient-driver", string(SQLiteDB), "DB client driver (sqlite, postgres)")
	f.String("dbclient-dsn", "file:microsonde.db", "DB client DSN")
	f.Int("dbclient-maxopenconns", 4, "DB client max open connections")
	f.Int("dbclient-maxidleconns", 4, "DB client max idle connections")
	f.Duration("dbclient-connmaxlifetime", 5*time.Minute, "DB client connection max lifetime")
	f.String("alertpublisher-subjectprefix", "microsonde", "Alert publisher subject prefix")
	f.Duration("alertpublisher-shutdowntimeout", 10*time.Second, "Alert publisher shutdown timeout")

	return load[APIConfig](args, f)
}

func load[T any](args []string, f *pflag.FlagSet) (*T, error) {
	ko := koanf.New(".")

	if err := f.Parse(args); err != nil {
		return nil, fmt.Errorf("parsing flags: %w", err)
	}

	if err := ko.Load(posflag.Provider(f, "-", ko), nil); err != nil {
		return nil, fmt.Errorf("loading flags config: %w", err)
	}

	if err := ko.Load(env.Provider(".", env.Opt{
		Prefix: envPrefix,
		TransformFunc: func(k, v string) (string, any) {
			k = strings.ReplaceAll(strings.ToLower(strings.TrimPrefix(k, envPrefix)), "_", ".")

			if strings.Contains(v, "|") {
				return k, strings.Split(v, "|")
			}

			return k, v
		},
	}), nil); err != nil {
		return nil, fmt.Errorf("load env config: %w", err)
	}

	var conf T
	if err := ko.UnmarshalWithConf("", &conf, koanf.UnmarshalConf{
		DecoderConfig: &mapstructure.DecoderConfig{
			DecodeHook: mapstructure.ComposeDecodeHookFunc(
				mapstructure.StringToTimeDurationHookFunc(),
				mapstructure.TextUnmarshallerHookFunc(),
				mapstructure.StringToSliceHookFunc(","),
			),
			WeaklyTypedInput: true,
		},
	}); err != nil {
		return nil, fmt.Errorf("unmarshal config: %w", err)
	}

	if err := validate(conf); err != nil {
		return nil, fmt.Errorf("invalid config: %w", err)
	}

	return &conf, nil
}

func validate[T any](conf T) error {
	v := validator.New(validator.WithRequiredStructEnabled())
	v.RegisterTagNameFunc(func(fld reflect.StructField) string {
		tag, _, _ := strings.Cut(fld.Tag.Get("koanf"), ",")
		if tag == "" || tag == "-" {
			return fld.Name
		}

		return tag
	})

	var errs []error

	if err := v.Struct(conf); err != nil {
		var vErrs validator.ValidationErrors
		if !errors.As(err, &vErrs) {
			return err
		}

		for _, fe := range vErrs {
			errs = append(errs, fe)
		}
	}

	return errors.Join(errs...)
}
