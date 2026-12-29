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

	Config struct {
		DB      DB      `koanf:"db"`
		Logging Logging `koanf:"logging"`
		Http    Http    `koanf:"http"`
		Nats    Nats    `koanf:"nats"`
		Alerts  Alerts  `koanf:"alerts"`
	}

	Http struct {
		Address         string        `koanf:"address"`
		ShutdownTimeout time.Duration `koanf:"shutdowntimeout"`
		ReadTimeout     time.Duration `koanf:"readtimeout"`
		WriteTimeout    time.Duration `koanf:"writetimeout"`
		IdleTimeout     time.Duration `koanf:"idletimeout"`
	}

	DB struct {
		Driver          DBDriver      `koanf:"driver"`
		Dsn             string        `koanf:"dsn"`
		MaxOpenConns    int           `koanf:"maxopenconns"`
		MaxIdleConns    int           `koanf:"maxidleconns"`
		ConnMaxLifetime time.Duration `koanf:"connmaxlifetime"`
	}

	Nats struct {
		Url             string        `koanf:"url"`
		ShutdownTimeout time.Duration `koanf:"shutdowntimeout"`
	}

	Logging struct {
		Level slog.Level `koanf:"level"`
	}

	Alerts struct {
		Subject string `koanf:"subject"`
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

func Load(args []string) (*Config, error) {
	ko := koanf.New(".")

	f := pflag.NewFlagSet("config", pflag.ContinueOnError)
	f.String("http-address", ":9119", "HTTP listen address")
	f.Duration("http-shutdowntimeout", 30*time.Second, "HTTP shutdown timeout")
	f.Duration("http-readtimeout", 5*time.Second, "HTTP read timeout")
	f.Duration("http-writetimeout", 10*time.Second, "HTTP write timeout")
	f.Duration("http-idletimeout", 60*time.Second, "HTTP idle timeout")
	f.String("db-driver", "sqlite", "DB driver (sqlite, postgres)")
	f.String("db-dsn", "file:microsonde.db", "DB DSN")
	f.Int("db-maxopenconns", 4, "DB max open connections")
	f.Int("db-maxidleconns", 4, "DB max idle connections")
	f.Duration("db-connmaxlifetime", 5*time.Minute, "DB connection max lifetime")
	f.String("nats-url", nats.DefaultURL, "NATS URL")
	f.Duration("nats-shutdowntimeout", 10*time.Second, "NATS shutdown timeout")
	f.String("alerts-subject", "microsonde.alerts", "Subject for alerts")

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

	var conf Config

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

func validate(conf Config) error {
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
