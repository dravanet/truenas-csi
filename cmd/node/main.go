package main

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	stdflag "flag"
	"fmt"
	"io"
	"log"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"github.com/dravanet/truenas-csi/pkg/config"
	"github.com/dravanet/truenas-csi/pkg/controller"
	"github.com/dravanet/truenas-csi/pkg/csi"
	"github.com/dravanet/truenas-csi/pkg/identity"
	"github.com/dravanet/truenas-csi/pkg/node"

	"github.com/namsral/flag"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"gopkg.in/yaml.v2"
)

const (
	unixProto = "unix://"
	tcpProto  = "tcp://"
)

func printUsage(w io.Writer) {
	fmt.Fprintln(w, "Usage:")
	fmt.Fprintln(w, "  truenas-csi [flags]")
	fmt.Fprintln(w, "  truenas-csi keygen [-alg <algorithm>]")
	fmt.Fprintln(w, "  truenas-csi migrate -config <legacy.yml> -out-dir <dir> [-force]")
}

func runKeygen(args []string, stdout, stderr io.Writer) int {
	flags := stdflag.NewFlagSet("keygen", stdflag.ContinueOnError)
	flags.SetOutput(stderr)
	keyAlgFlag := flags.String(
		"alg",
		string(config.DefaultKeyType),
		"signing key algorithm: ml-dsa-65 (default), ml-dsa-44, or ml-dsa-87",
	)
	flags.Usage = func() {
		fmt.Fprintln(stderr, "usage: truenas-csi keygen [-alg <algorithm>]")
	}
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, stdflag.ErrHelp) {
			return 0
		}
		return 2
	}
	if flags.NArg() != 0 {
		flags.Usage()
		return 2
	}

	keyType, err := config.ParseKeyType(*keyAlgFlag)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	privateKey, publicKey, err := config.GenerateKeyPairForType(keyType)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	if _, err := fmt.Fprintf(
		stdout,
		"privatekeyalg: %s\nprivatekey: %s\npublickey: %s\n",
		keyType,
		privateKey,
		publicKey,
	); err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	return 0
}

func runMigrate(args []string, stdout, stderr io.Writer) int {
	flags := stdflag.NewFlagSet("migrate", stdflag.ContinueOnError)
	flags.SetOutput(stderr)
	inputPath := flags.String("config", "", "legacy controller configuration YAML")
	outDir := flags.String("out-dir", "", "output directory")
	force := flags.Bool("force", false, "overwrite existing output files")
	flags.Usage = func() {
		fmt.Fprintln(stderr, "usage: truenas-csi migrate -config <legacy.yml> -out-dir <dir> [-force]")
	}
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, stdflag.ErrHelp) {
			return 0
		}
		return 2
	}
	if flags.NArg() != 0 || *inputPath == "" || *outDir == "" {
		flags.Usage()
		return 2
	}

	cfgData, err := os.ReadFile(*inputPath)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	var cfg config.CSIConfiguration
	if err := yaml.Unmarshal(cfgData, &cfg); err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}

	result, err := config.Migrate(cfg)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}

	writtenPaths, err := writeMigrationOutputs(*outDir, result, *force)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	for _, path := range writtenPaths {
		fmt.Fprintf(stdout, "wrote %s\n", path)
	}
	return 0
}

type outputFile struct {
	path string
	data []byte
	mode os.FileMode
}

func middlewareFilename(name string) string {
	escaped := url.PathEscape(name)
	escaped = strings.ReplaceAll(escaped, `\`, "%5C")
	return escaped + ".yml"
}

func writeMigrationOutputs(outDir string, result *config.MigrationResult, force bool) ([]string, error) {
	goData, err := yaml.Marshal(result.GoConfiguration)
	if err != nil {
		return nil, fmt.Errorf("marshal Go configuration: %w", err)
	}
	helmData, err := yaml.Marshal(result.HelmValues)
	if err != nil {
		return nil, fmt.Errorf("marshal Helm values: %w", err)
	}

	goPath := filepath.Join(outDir, "controller.yml")
	helmPath := filepath.Join(outDir, "helm-values.yml")
	files := []outputFile{
		{
			path: goPath,
			data: goData,
			mode: 0o600,
		},
		{
			path: helmPath,
			data: helmData,
			mode: 0o600,
		},
	}

	names := make([]string, 0, len(result.Middleware))
	for name := range result.Middleware {
		names = append(names, name)
	}
	sort.Strings(names)

	for _, name := range names {
		data, err := yaml.Marshal(result.Middleware[name])
		if err != nil {
			return nil, fmt.Errorf("marshal middleware configuration for NAS %q: %w", name, err)
		}
		files = append(files, outputFile{
			path: filepath.Join(outDir, "middleware", middlewareFilename(name)),
			data: data,
			mode: 0o600,
		})
	}

	middlewareDir := filepath.Join(outDir, "middleware")
	if err := os.MkdirAll(middlewareDir, 0o700); err != nil {
		return nil, err
	}
	if err := os.Chmod(outDir, 0o700); err != nil {
		return nil, err
	}
	if err := os.Chmod(middlewareDir, 0o700); err != nil {
		return nil, err
	}
	if !force {
		for _, file := range files {
			if _, err := os.Lstat(file.path); err == nil {
				return nil, fmt.Errorf(
					"output file %s already exists (use -force to overwrite)",
					file.path,
				)
			} else if !os.IsNotExist(err) {
				return nil, err
			}
		}
	}

	writtenPaths := make([]string, 0, len(files))
	for _, file := range files {
		if err := writeFileAtomically(file.path, file.data, file.mode); err != nil {
			return nil, err
		}
		writtenPaths = append(writtenPaths, file.path)
	}
	return writtenPaths, nil
}

func writeFileAtomically(path string, data []byte, mode os.FileMode) error {
	dir := filepath.Dir(path)
	tmp, err := os.CreateTemp(dir, ".truenas-csi-*")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	cleanup := func() {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
	}

	if err := tmp.Chmod(mode); err != nil {
		cleanup()
		return err
	}
	if _, err := tmp.Write(data); err != nil {
		cleanup()
		return err
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}
	if err := os.Rename(tmpPath, path); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}
	return nil
}

func run(args []string, stdout, stderr io.Writer) int {
	if len(args) > 0 {
		switch args[0] {
		case "keygen":
			return runKeygen(args[1:], stdout, stderr)
		case "migrate":
			return runMigrate(args[1:], stdout, stderr)
		case "help":
			printUsage(stdout)
			return 0
		}
	}

	return runServer()
}

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

func runServer() int {
	hostname, _ := os.Hostname()

	csiEndpoint := flag.String("csi-endpoint", "unix:///csi/csi.sock", "CSI Endpoint address")
	csiNodeId := flag.String("csi-node-id", hostname, "CSI Node ID reported in NodeInfo")
	controllerConfig := flag.String("controller-config", "", "Configuration for CSI, enables Controller services")
	tlsCert := flag.String("tls-cert", "", "TLS Certificate")
	tlsKey := flag.String("tls-key", "", "TLS Private key")
	tlsCA := flag.String("tls-ca", "", "TLS Certificate Authority")

	flag.Parse()

	var controllerServer csi.ControllerServer

	if *controllerConfig != "" {
		cfgData, err := os.ReadFile(*controllerConfig)
		if err != nil {
			log.Fatal(err)
		}
		var cfg config.CSIConfiguration
		if err = yaml.Unmarshal(cfgData, &cfg); err != nil {
			log.Fatal(err)
		}

		if err = cfg.Validate(); err != nil {
			log.Fatal(err)
		}

		controllerServer, err = controller.New(cfg)
		if err != nil {
			log.Fatal(err)
		}
	}

	var lis net.Listener
	var err error
	var opts []grpc.ServerOption

	if *tlsCert != "" && *tlsKey != "" {
		var tlsConfig tls.Config

		cert, err := tls.LoadX509KeyPair(*tlsCert, *tlsKey)
		if err != nil {
			log.Fatal(err)
		}
		tlsConfig.Certificates = []tls.Certificate{cert}

		if *tlsCA != "" {
			roots := x509.NewCertPool()
			cacerts, err := os.ReadFile(*tlsCA)
			if err != nil {
				log.Fatal(err)
			}
			roots.AppendCertsFromPEM(cacerts)

			tlsConfig.ClientAuth = tls.RequireAndVerifyClientCert
			tlsConfig.ClientCAs = roots
		}

		opts = append(opts, grpc.Creds(credentials.NewTLS(&tlsConfig)))
	}

	if strings.HasPrefix(*csiEndpoint, tcpProto) {
		address := strings.TrimPrefix(*csiEndpoint, tcpProto)

		lis, err = net.Listen("tcp", address)
	} else if strings.HasPrefix(*csiEndpoint, unixProto) {
		address := strings.TrimPrefix(*csiEndpoint, unixProto)
		if err = os.Remove(address); err != nil && !os.IsNotExist(err) {
			log.Fatalf("Failed removing existing socket: %+v", err)
		}

		lis, err = net.Listen("unix", address)
	} else {
		log.Fatalf("Only %s or %s endpoints are supported", unixProto, tcpProto)
	}

	if err != nil {
		log.Fatal(err)
	}

	server := grpc.NewServer(opts...)

	identityServer := identity.New(controllerServer != nil)
	csi.RegisterIdentityServer(server, identityServer)

	if controllerServer != nil {
		csi.RegisterControllerServer(server, controllerServer)
	}

	nodeServer := node.New(*csiNodeId)
	csi.RegisterNodeServer(server, nodeServer)

	server.Serve(lis)

	return 0
}
