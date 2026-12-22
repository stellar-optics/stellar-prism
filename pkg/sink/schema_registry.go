package sink

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/dynamicpb"

	"github.com/stellar-optics/stellar-prism/pkg/stream"
)

// KafkaFormat selects the wire encoding for Kafka message values.
type KafkaFormat string

const (
	// KafkaFormatJSON encodes each record as JSON matching `prism --json`.
	KafkaFormatJSON KafkaFormat = "json"
	// KafkaFormatAvro encodes each record in Confluent Avro wire format.
	KafkaFormatAvro KafkaFormat = "avro"
	// KafkaFormatProtobuf encodes each record in Confluent Protobuf wire format.
	KafkaFormatProtobuf KafkaFormat = "protobuf"
)

// ParseKafkaFormat validates a --sink-kafka-format value.
func ParseKafkaFormat(s string) (KafkaFormat, error) {
	switch f := KafkaFormat(strings.ToLower(strings.TrimSpace(s))); f {
	case "", KafkaFormatJSON:
		return KafkaFormatJSON, nil
	case KafkaFormatAvro:
		return KafkaFormatAvro, nil
	case KafkaFormatProtobuf:
		return KafkaFormatProtobuf, nil
	default:
		return "", fmt.Errorf("kafka: unknown format %q; use %q, %q or %q",
			s, KafkaFormatJSON, KafkaFormatAvro, KafkaFormatProtobuf)
	}
}

// SchemaType identifies the schema format in a Confluent Schema Registry.
type SchemaType string

const (
	SchemaTypeAvro     SchemaType = "AVRO"
	SchemaTypeProtobuf SchemaType = "PROTOBUF"
)

// SchemaRegistryConfig configures a Confluent-compatible Schema Registry client.
type SchemaRegistryConfig struct {
	// URL is the base URL of the Schema Registry (e.g. https://registry:8081).
	URL string
	// Username and Password configure HTTP Basic authentication.
	Username string
	Password string
	// BearerToken configures HTTP Bearer authentication when set.
	BearerToken string
	// TLSCAFile, TLSCertFile, and TLSKeyFile configure custom CA and mTLS.
	TLSCAFile   string
	TLSCertFile string
	TLSKeyFile  string
	// TLSInsecureSkipVerify disables server certificate verification.
	TLSInsecureSkipVerify bool
	// Timeout bounds HTTP requests. Zero defaults to 10s.
	Timeout time.Duration
	// Client overrides the HTTP client when non-nil (used by tests).
	Client *http.Client
}

// SchemaRegistryClient registers and fetches schemas against a Confluent-compatible
// Schema Registry over HTTP(S).
type SchemaRegistryClient struct {
	baseURL     string
	username    string
	password    string
	bearerToken string
	client      *http.Client

	mu    sync.Mutex
	cache map[string]uint32
}

// NewSchemaRegistryClient validates cfg and builds a SchemaRegistryClient.
func NewSchemaRegistryClient(cfg SchemaRegistryConfig) (*SchemaRegistryClient, error) {
	rawURL := strings.TrimSpace(cfg.URL)
	if rawURL == "" {
		return nil, fmt.Errorf("schema registry: URL is required")
	}
	parsed, err := url.Parse(rawURL)
	if err != nil {
		return nil, fmt.Errorf("schema registry: invalid URL: %w", err)
	}
	if parsed.Scheme != "http" && parsed.Scheme != "https" {
		return nil, fmt.Errorf("schema registry: URL %q must use http or https", cfg.URL)
	}
	if parsed.Host == "" {
		return nil, fmt.Errorf("schema registry: URL %q has no host", cfg.URL)
	}
	if (cfg.TLSCertFile != "") != (cfg.TLSKeyFile != "") {
		return nil, fmt.Errorf("schema registry: TLSCertFile and TLSKeyFile must both be set")
	}

	timeout := cfg.Timeout
	if timeout <= 0 {
		timeout = 10 * time.Second
	}

	client := cfg.Client
	if client == nil {
		tlsCfg := &tls.Config{
			MinVersion:         tls.VersionTLS12,
			InsecureSkipVerify: cfg.TLSInsecureSkipVerify, //nolint:gosec // explicit operator opt-in
		}
		if cfg.TLSCAFile != "" {
			caPEM, err := os.ReadFile(cfg.TLSCAFile)
			if err != nil {
				return nil, fmt.Errorf("schema registry: reading CA file: %w", err)
			}
			pool := x509.NewCertPool()
			if !pool.AppendCertsFromPEM(caPEM) {
				return nil, fmt.Errorf("schema registry: no valid certificates in %s", cfg.TLSCAFile)
			}
			tlsCfg.RootCAs = pool
		}
		if cfg.TLSCertFile != "" {
			cert, err := tls.LoadX509KeyPair(cfg.TLSCertFile, cfg.TLSKeyFile)
			if err != nil {
				return nil, fmt.Errorf("schema registry: loading client keypair: %w", err)
			}
			tlsCfg.Certificates = []tls.Certificate{cert}
		}
		client = &http.Client{
			Timeout: timeout,
			Transport: &http.Transport{
				TLSClientConfig: tlsCfg,
			},
		}
	}

	return &SchemaRegistryClient{
		baseURL:     strings.TrimRight(rawURL, "/"),
		username:    cfg.Username,
		password:    cfg.Password,
		bearerToken: cfg.BearerToken,
		client:      client,
		cache:       make(map[string]uint32),
	}, nil
}

// Register registers schema under subject and caches the returned schema ID.
func (c *SchemaRegistryClient) Register(ctx context.Context, subject string, schemaType SchemaType, schema string) (uint32, error) {
	cacheKey := string(schemaType) + ":" + subject
	c.mu.Lock()
	if id, ok := c.cache[cacheKey]; ok {
		c.mu.Unlock()
		return id, nil
	}
	c.mu.Unlock()

	payload, err := json.Marshal(struct {
		Schema     string     `json:"schema"`
		SchemaType SchemaType `json:"schemaType"`
	}{
		Schema:     schema,
		SchemaType: schemaType,
	})
	if err != nil {
		return 0, fmt.Errorf("schema registry: marshaling request: %w", err)
	}

	endpoint := fmt.Sprintf("%s/subjects/%s/versions", c.baseURL, url.PathEscape(subject))
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(payload))
	if err != nil {
		return 0, fmt.Errorf("schema registry: building request: %w", err)
	}
	req.Header.Set("Content-Type", "application/vnd.schemaregistry.v1+json")
	c.applyAuth(req)

	resp, err := c.client.Do(req)
	if err != nil {
		return 0, fmt.Errorf("schema registry: registering %s: %w", subject, err)
	}
	defer func() { _ = resp.Body.Close() }()

	body, err := io.ReadAll(io.LimitReader(resp.Body, 16<<10))
	if err != nil {
		return 0, fmt.Errorf("schema registry: reading response: %w", err)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return 0, fmt.Errorf("schema registry: %s responded %s: %s",
			subject, http.StatusText(resp.StatusCode), strings.TrimSpace(string(body)))
	}

	var out struct {
		ID uint32 `json:"id"`
	}
	if err := json.Unmarshal(body, &out); err != nil {
		return 0, fmt.Errorf("schema registry: decoding response: %w", err)
	}
	if out.ID == 0 {
		return 0, fmt.Errorf("schema registry: server returned invalid schema id 0")
	}

	c.mu.Lock()
	c.cache[cacheKey] = out.ID
	c.mu.Unlock()
	return out.ID, nil
}

// GetByID fetches a registered schema by its numeric ID.
func (c *SchemaRegistryClient) GetByID(ctx context.Context, id uint32) (string, SchemaType, error) {
	endpoint := fmt.Sprintf("%s/schemas/ids/%d", c.baseURL, id)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return "", "", fmt.Errorf("schema registry: building request: %w", err)
	}
	c.applyAuth(req)

	resp, err := c.client.Do(req)
	if err != nil {
		return "", "", fmt.Errorf("schema registry: fetching schema %d: %w", id, err)
	}
	defer func() { _ = resp.Body.Close() }()

	body, err := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
	if err != nil {
		return "", "", fmt.Errorf("schema registry: reading response: %w", err)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return "", "", fmt.Errorf("schema registry: id %d responded %s: %s",
			id, http.StatusText(resp.StatusCode), strings.TrimSpace(string(body)))
	}

	var out struct {
		Schema     string     `json:"schema"`
		SchemaType SchemaType `json:"schemaType"`
	}
	if err := json.Unmarshal(body, &out); err != nil {
		return "", "", fmt.Errorf("schema registry: decoding response: %w", err)
	}
	if out.SchemaType == "" {
		out.SchemaType = SchemaTypeAvro
	}
	return out.Schema, out.SchemaType, nil
}

func (c *SchemaRegistryClient) applyAuth(req *http.Request) {
	if c.bearerToken != "" {
		req.Header.Set("Authorization", "Bearer "+c.bearerToken)
		return
	}
	if c.username != "" || c.password != "" {
		req.SetBasicAuth(c.username, c.password)
	}
}

// PrismRecordAvroSchema is the Avro schema generated from schema/record.v1.json.
const PrismRecordAvroSchema = `{
  "type": "record",
  "name": "PrismRecord",
  "namespace": "io.stellaroptics.prism.v1",
  "doc": "Canonical Stellar Prism stream record derived from prism.record/v1.",
  "fields": [
    {"name": "kind", "type": "string"},
    {"name": "id", "type": "string"},
    {"name": "ledger", "type": "long"},
    {"name": "time", "type": "string"},
    {"name": "schema", "type": "string", "default": "prism.record/v1"},
    {"name": "contract_id", "type": ["null", "string"], "default": null},
    {"name": "tx_hash", "type": ["null", "string"], "default": null},
    {"name": "successful", "type": ["null", "boolean"], "default": null},
    {"name": "record_json", "type": "string"}
  ]
}`

// PrismRecordProtoSchema is the Protobuf schema generated from schema/record.v1.json.
const PrismRecordProtoSchema = `syntax = "proto3";

package prism.v1;

message PrismRecord {
  string kind = 1;
  string id = 2;
  uint64 ledger = 3;
  string time = 4;
  string schema = 5;
  optional string contract_id = 6;
  optional string tx_hash = 7;
  optional bool successful = 8;
  string record_json = 9;
}
`

// PrismRecordEnvelope is the typed representation encoded into Avro or Protobuf.
type PrismRecordEnvelope struct {
	Kind       string
	ID         string
	Ledger     uint64
	Time       string
	Schema     string
	ContractID *string
	TxHash     *string
	Successful *bool
	RecordJSON string
}

func buildRecordEnvelope(r stream.Record, decode bool) (PrismRecordEnvelope, error) {
	rawJSON, err := EncodeRecord(r, decode)
	if err != nil {
		return PrismRecordEnvelope{}, err
	}

	env := PrismRecordEnvelope{
		Kind:       string(r.Kind),
		ID:         r.ID,
		Ledger:     uint64(r.Ledger),
		Time:       r.Time.UTC().Format(time.RFC3339Nano),
		Schema:     fmt.Sprintf("prism.record/v%d", RecordSchemaVersion),
		RecordJSON: string(rawJSON),
	}
	if r.Event != nil && r.Event.ContractID != "" {
		cid := r.Event.ContractID
		env.ContractID = &cid
	}
	if h := txHash(r); h != "" {
		env.TxHash = &h
	}
	if r.Transaction != nil {
		s := r.Transaction.Successful
		env.Successful = &s
	}
	return env, nil
}

// EncodeConfluentAvro encodes r into Confluent Schema Registry Avro wire format:
// 0x00 || 4-byte big-endian schemaID || Avro binary payload.
func EncodeConfluentAvro(schemaID uint32, r stream.Record, decode bool) ([]byte, error) {
	env, err := buildRecordEnvelope(r, decode)
	if err != nil {
		return nil, err
	}

	var buf bytes.Buffer
	buf.WriteByte(0x00)
	var idBytes [4]byte
	binary.BigEndian.PutUint32(idBytes[:], schemaID)
	buf.Write(idBytes[:])

	writeAvroString(&buf, env.Kind)
	writeAvroString(&buf, env.ID)
	writeAvroLong(&buf, int64(env.Ledger))
	writeAvroString(&buf, env.Time)
	writeAvroString(&buf, env.Schema)
	writeAvroNullableString(&buf, env.ContractID)
	writeAvroNullableString(&buf, env.TxHash)
	writeAvroNullableBool(&buf, env.Successful)
	writeAvroString(&buf, env.RecordJSON)

	return buf.Bytes(), nil
}

// DecodeConfluentAvro decodes a Confluent Avro wire-format message into a schema ID and envelope.
func DecodeConfluentAvro(data []byte) (uint32, PrismRecordEnvelope, error) {
	if len(data) < 5 || data[0] != 0x00 {
		return 0, PrismRecordEnvelope{}, fmt.Errorf("avro: invalid Confluent wire header")
	}
	schemaID := binary.BigEndian.Uint32(data[1:5])
	rd := bytes.NewReader(data[5:])

	var env PrismRecordEnvelope
	var err error
	if env.Kind, err = readAvroString(rd); err != nil {
		return 0, PrismRecordEnvelope{}, err
	}
	if env.ID, err = readAvroString(rd); err != nil {
		return 0, PrismRecordEnvelope{}, err
	}
	ledger, err := readAvroLong(rd)
	if err != nil {
		return 0, PrismRecordEnvelope{}, err
	}
	env.Ledger = uint64(ledger)
	if env.Time, err = readAvroString(rd); err != nil {
		return 0, PrismRecordEnvelope{}, err
	}
	if env.Schema, err = readAvroString(rd); err != nil {
		return 0, PrismRecordEnvelope{}, err
	}
	if env.ContractID, err = readAvroNullableString(rd); err != nil {
		return 0, PrismRecordEnvelope{}, err
	}
	if env.TxHash, err = readAvroNullableString(rd); err != nil {
		return 0, PrismRecordEnvelope{}, err
	}
	if env.Successful, err = readAvroNullableBool(rd); err != nil {
		return 0, PrismRecordEnvelope{}, err
	}
	if env.RecordJSON, err = readAvroString(rd); err != nil {
		return 0, PrismRecordEnvelope{}, err
	}
	return schemaID, env, nil
}

func writeAvroLong(buf *bytes.Buffer, n int64) {
	var tmp [binary.MaxVarintLen64]byte
	encoded := uint64((n << 1) ^ (n >> 63))
	i := binary.PutUvarint(tmp[:], encoded)
	buf.Write(tmp[:i])
}

func writeAvroString(buf *bytes.Buffer, s string) {
	writeAvroLong(buf, int64(len(s)))
	buf.WriteString(s)
}

func writeAvroNullableString(buf *bytes.Buffer, s *string) {
	if s == nil {
		writeAvroLong(buf, 0)
		return
	}
	writeAvroLong(buf, 1)
	writeAvroString(buf, *s)
}

func writeAvroNullableBool(buf *bytes.Buffer, b *bool) {
	if b == nil {
		writeAvroLong(buf, 0)
		return
	}
	writeAvroLong(buf, 1)
	if *b {
		buf.WriteByte(1)
	} else {
		buf.WriteByte(0)
	}
}

func readAvroLong(rd *bytes.Reader) (int64, error) {
	u, err := binary.ReadUvarint(rd)
	if err != nil {
		return 0, fmt.Errorf("avro: reading varint: %w", err)
	}
	return int64((u >> 1) ^ -(u & 1)), nil
}

func readAvroString(rd *bytes.Reader) (string, error) {
	n, err := readAvroLong(rd)
	if err != nil || n < 0 {
		return "", fmt.Errorf("avro: invalid string length %d: %w", n, err)
	}
	b := make([]byte, n)
	if _, err := io.ReadFull(rd, b); err != nil {
		return "", fmt.Errorf("avro: reading string: %w", err)
	}
	return string(b), nil
}

func readAvroNullableString(rd *bytes.Reader) (*string, error) {
	idx, err := readAvroLong(rd)
	if err != nil {
		return nil, err
	}
	if idx == 0 {
		return nil, nil
	}
	s, err := readAvroString(rd)
	if err != nil {
		return nil, err
	}
	return &s, nil
}

func readAvroNullableBool(rd *bytes.Reader) (*bool, error) {
	idx, err := readAvroLong(rd)
	if err != nil {
		return nil, err
	}
	if idx == 0 {
		return nil, nil
	}
	v, err := rd.ReadByte()
	if err != nil {
		return nil, fmt.Errorf("avro: reading bool: %w", err)
	}
	b := v != 0
	return &b, nil
}

var prismRecordMessageDesc = sync.OnceValue(func() protoreflect.MessageDescriptor {
	fdp := &descriptorpb.FileDescriptorProto{
		Name:    proto.String("prism/v1/record.proto"),
		Package: proto.String("prism.v1"),
		Syntax:  proto.String("proto3"),
		MessageType: []*descriptorpb.DescriptorProto{
			{
				Name: proto.String("PrismRecord"),
				Field: []*descriptorpb.FieldDescriptorProto{
					{Name: proto.String("kind"), Number: proto.Int32(1), Label: descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(), Type: descriptorpb.FieldDescriptorProto_TYPE_STRING.Enum()},
					{Name: proto.String("id"), Number: proto.Int32(2), Label: descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(), Type: descriptorpb.FieldDescriptorProto_TYPE_STRING.Enum()},
					{Name: proto.String("ledger"), Number: proto.Int32(3), Label: descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(), Type: descriptorpb.FieldDescriptorProto_TYPE_UINT64.Enum()},
					{Name: proto.String("time"), Number: proto.Int32(4), Label: descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(), Type: descriptorpb.FieldDescriptorProto_TYPE_STRING.Enum()},
					{Name: proto.String("schema"), Number: proto.Int32(5), Label: descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(), Type: descriptorpb.FieldDescriptorProto_TYPE_STRING.Enum()},
					{Name: proto.String("contract_id"), Number: proto.Int32(6), Label: descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(), Type: descriptorpb.FieldDescriptorProto_TYPE_STRING.Enum(), Proto3Optional: proto.Bool(true), OneofIndex: proto.Int32(0)},
					{Name: proto.String("tx_hash"), Number: proto.Int32(7), Label: descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(), Type: descriptorpb.FieldDescriptorProto_TYPE_STRING.Enum(), Proto3Optional: proto.Bool(true), OneofIndex: proto.Int32(1)},
					{Name: proto.String("successful"), Number: proto.Int32(8), Label: descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(), Type: descriptorpb.FieldDescriptorProto_TYPE_BOOL.Enum(), Proto3Optional: proto.Bool(true), OneofIndex: proto.Int32(2)},
					{Name: proto.String("record_json"), Number: proto.Int32(9), Label: descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(), Type: descriptorpb.FieldDescriptorProto_TYPE_STRING.Enum()},
				},
				OneofDecl: []*descriptorpb.OneofDescriptorProto{
					{Name: proto.String("_contract_id")},
					{Name: proto.String("_tx_hash")},
					{Name: proto.String("_successful")},
				},
			},
		},
	}
	fd, err := protodesc.NewFile(fdp, nil)
	if err != nil {
		panic(fmt.Sprintf("prism/v1/record.proto descriptor: %v", err))
	}
	return fd.Messages().ByName("PrismRecord")
})

// EncodeConfluentProtobuf encodes r into Confluent Schema Registry Protobuf wire format:
// 0x00 || 4-byte big-endian schemaID || 0x00 (single-message index) || protobuf payload.
func EncodeConfluentProtobuf(schemaID uint32, r stream.Record, decode bool) ([]byte, error) {
	env, err := buildRecordEnvelope(r, decode)
	if err != nil {
		return nil, err
	}

	md := prismRecordMessageDesc()
	msg := dynamicpb.NewMessage(md)
	fields := md.Fields()
	msg.Set(fields.ByName("kind"), protoreflect.ValueOfString(env.Kind))
	msg.Set(fields.ByName("id"), protoreflect.ValueOfString(env.ID))
	msg.Set(fields.ByName("ledger"), protoreflect.ValueOfUint64(env.Ledger))
	msg.Set(fields.ByName("time"), protoreflect.ValueOfString(env.Time))
	msg.Set(fields.ByName("schema"), protoreflect.ValueOfString(env.Schema))
	if env.ContractID != nil {
		msg.Set(fields.ByName("contract_id"), protoreflect.ValueOfString(*env.ContractID))
	}
	if env.TxHash != nil {
		msg.Set(fields.ByName("tx_hash"), protoreflect.ValueOfString(*env.TxHash))
	}
	if env.Successful != nil {
		msg.Set(fields.ByName("successful"), protoreflect.ValueOfBool(*env.Successful))
	}
	msg.Set(fields.ByName("record_json"), protoreflect.ValueOfString(env.RecordJSON))

	raw, err := proto.Marshal(msg)
	if err != nil {
		return nil, fmt.Errorf("protobuf: marshaling PrismRecord: %w", err)
	}

	out := make([]byte, 0, 6+len(raw))
	out = append(out, 0x00)
	var idBytes [4]byte
	binary.BigEndian.PutUint32(idBytes[:], schemaID)
	out = append(out, idBytes[:]...)
	out = append(out, 0x00) // Confluent message index array [0]
	out = append(out, raw...)
	return out, nil
}

// DecodeConfluentProtobuf decodes a Confluent Protobuf wire-format message into a schema ID and envelope.
func DecodeConfluentProtobuf(data []byte) (uint32, PrismRecordEnvelope, error) {
	if len(data) < 6 || data[0] != 0x00 {
		return 0, PrismRecordEnvelope{}, fmt.Errorf("protobuf: invalid Confluent wire header")
	}
	schemaID := binary.BigEndian.Uint32(data[1:5])
	payload := data[5:]
	if payload[0] == 0x00 {
		payload = payload[1:]
	} else {
		count, n := binary.Uvarint(payload)
		if n <= 0 {
			return 0, PrismRecordEnvelope{}, fmt.Errorf("protobuf: invalid message index")
		}
		payload = payload[n:]
		for range count {
			_, m := binary.Uvarint(payload)
			if m <= 0 {
				return 0, PrismRecordEnvelope{}, fmt.Errorf("protobuf: invalid message index entry")
			}
			payload = payload[m:]
		}
	}

	md := prismRecordMessageDesc()
	msg := dynamicpb.NewMessage(md)
	if err := proto.Unmarshal(payload, msg); err != nil {
		return 0, PrismRecordEnvelope{}, fmt.Errorf("protobuf: unmarshaling PrismRecord: %w", err)
	}

	fields := md.Fields()
	env := PrismRecordEnvelope{
		Kind:       msg.Get(fields.ByName("kind")).String(),
		ID:         msg.Get(fields.ByName("id")).String(),
		Ledger:     msg.Get(fields.ByName("ledger")).Uint(),
		Time:       msg.Get(fields.ByName("time")).String(),
		Schema:     msg.Get(fields.ByName("schema")).String(),
		RecordJSON: msg.Get(fields.ByName("record_json")).String(),
	}
	if f := fields.ByName("contract_id"); msg.Has(f) {
		v := msg.Get(f).String()
		env.ContractID = &v
	}
	if f := fields.ByName("tx_hash"); msg.Has(f) {
		v := msg.Get(f).String()
		env.TxHash = &v
	}
	if f := fields.ByName("successful"); msg.Has(f) {
		v := msg.Get(f).Bool()
		env.Successful = &v
	}
	return schemaID, env, nil
}
