package handlers

import (
	"math"
	"testing"
	"time"

	"github.com/planetscale/fivetran-source/lib"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	fivetransdk "github.com/planetscale/fivetran-source/fivetran_sdk.v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/sqltypes"
	querypb "vitess.io/vitess/go/vt/proto/query"
)

func TestCanSerializeInsert(t *testing.T) {
	timestamp := "2006-01-02 15:04:05"
	row, s, err := generateTestRecord("PhaniRaj")
	require.NoError(t, err)
	tl := &testLogSender{}
	l := NewSchemaAwareSerializer(tl, "", true, &fivetransdk.SchemaList{Schemas: []*fivetransdk.Schema{s}}, map[string]map[string]map[string]ValueMap{})

	schema := &fivetransdk.SchemaSelection{
		Included:   true,
		SchemaName: s.Name,
	}
	table := &fivetransdk.TableSelection{
		TableName: "Customers",
		Included:  true,
		Columns:   map[string]bool{},
	}

	for _, f := range row.Fields {
		table.Columns[f.Name] = true
	}

	for i := 0; i < 3; i++ {
		err = l.Record(row, schema, table, lib.OpType_Insert)
		assert.NoError(t, err)
		assert.NotNil(t, tl.lastResponse)
	}

	operation := tl.lastResponse

	operationRecord, ok := operation.Operation.(*fivetransdk.UpdateResponse_Record)
	assert.Truef(t, ok, "recordResponse Operation is not of type %s", "UpdateResponse_Record")

	assert.Equal(t, fivetransdk.RecordType_UPSERT, operationRecord.Record.Type)
	data := operationRecord.Record.Data
	assert.NotNil(t, data)

	assert.Equal(t, int32(123), data["customer_id"].GetInt())
	assert.Equal(t, "string:\"PhaniRaj\"", data["name"].String())
	assert.Equal(t, "string:\"Something great comes this way\"", data["notes"].String())
	assert.False(t, data["is_deleted"].GetBool())
	assert.Equal(t, "156.123", data["decimal"].GetDecimal())
	assert.Equal(t, []byte("profiles/phanatic.jpg"), data["profile_pic"].GetBinary())
	assert.Equal(t, "{'home': 'phanatic.dev'}", data["sitemap"].GetJson())
	assert.Equal(t, int64(math.MaxInt64), data["long_value"].GetLong())
	assert.Equal(t, math.MaxFloat64, data["double_value"].GetDouble())
	assert.Equal(t, float32(123.456), data["float_value"].GetFloat())
	dateValue, err := time.Parse("2006-01-02", "2004-12-12")
	require.NoError(t, err)
	assert.Equal(t, timestamppb.New(dateValue).Nanos, data["date_value"].GetNaiveDate().Nanos)
	dts, err := time.Parse(timestamp, "2006-01-02 15:04:05")
	require.NoError(t, err)
	assert.Equal(t, timestamppb.New(dts).Nanos, data["timestamp_value"].GetUtcDatetime().Nanos)
	dt, err := time.Parse("2006-01-02 15:04:05", "2021-01-19 03:14:07.999999")
	require.NoError(t, err)
	assert.Equal(t, timestamppb.New(dt).Nanos, data["datetime_value"].GetNaiveDatetime().Nanos)
	assert.True(t, data["tiny_int_as_bool_value"].GetBool())
	assert.Equal(t, "string:\"enum_value\"", data["enum_value"].String())
}

func TestRecordReturnsSenderError(t *testing.T) {
	row, s, err := generateTestRecord("PhaniRaj")
	require.NoError(t, err)
	tl := &testLogSender{sendError: assert.AnError}
	l := NewSchemaAwareSerializer(tl, "", true, &fivetransdk.SchemaList{Schemas: []*fivetransdk.Schema{s}}, map[string]map[string]map[string]ValueMap{})

	schema := &fivetransdk.SchemaSelection{
		Included:   true,
		SchemaName: s.Name,
	}
	table := &fivetransdk.TableSelection{
		TableName: "Customers",
		Included:  true,
		Columns:   map[string]bool{},
	}
	for _, f := range row.Fields {
		table.Columns[f.Name] = true
	}

	err = l.Record(row, schema, table, lib.OpType_Insert)
	assert.ErrorIs(t, err, assert.AnError)
}

func TestConvertRowToMapRequiresMatchingColumnCount(t *testing.T) {
	tests := []struct {
		name    string
		row     sqltypes.Row
		columns []string
		wantErr string
	}{
		{
			name:    "extra value",
			row:     sqltypes.Row{sqltypes.NewInt32(1), sqltypes.NewVarChar("extra")},
			columns: []string{"id"},
			wantErr: "row value count 2 does not match column count 1",
		},
		{
			name:    "missing value",
			row:     sqltypes.Row{sqltypes.NewInt32(1)},
			columns: []string{"id", "name"},
			wantErr: "row value count 1 does not match column count 2",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := convertRowToMap(&tt.row, tt.columns)
			require.Error(t, err)
			assert.Contains(t, err.Error(), tt.wantErr)
		})
	}
}

func TestCanSerializeMappedEnumsAndSets(t *testing.T) {
	fivetranSchema := fivetransdk.Schema{
		Name: "Customers",
		Tables: []*fivetransdk.Table{
			{
				Name: "customers",
				Columns: []*fivetransdk.Column{
					{Name: "email", Type: fivetransdk.DataType_STRING},
					{Name: "locations", Type: fivetransdk.DataType_JSON},
					{Name: "customer_type", Type: fivetransdk.DataType_STRING},
				},
			},
		},
	}

	mappedEnumValue, err := sqltypes.NewValue(querypb.Type_ENUM, []byte("employee"))
	assert.NoError(t, err)
	mappedSetValue, err := sqltypes.NewValue(querypb.Type_SET, []byte("San Francisco,New York"))
	assert.NoError(t, err)
	rows := &sqltypes.Result{
		Fields: []*querypb.Field{
			{
				Name:         "email",
				Type:         querypb.Type_VARCHAR,
				ColumnLength: 21,
				Charset:      63,
				Flags:        32928,
			},
			{
				Name:  "locations",
				Type:  querypb.Type_SET,
				Flags: 32928,
			},
			{
				Name:  "customer_type",
				Type:  querypb.Type_ENUM,
				Flags: 32928,
			},
		},
		Rows: [][]sqltypes.Value{
			// SET and ENUM values appear as their mapped values during copy phase
			{sqltypes.NewVarChar("customer-2@customer.com"), mappedSetValue, mappedEnumValue},
		},
	}

	tl := &testLogSender{}
	l := NewSchemaAwareSerializer(tl, "", true, &fivetransdk.SchemaList{Schemas: []*fivetransdk.Schema{&fivetranSchema}}, map[string]map[string]map[string]ValueMap{
		"Customers": {
			"customers": {
				"locations":     {columnType: "set", values: []string{"San Francisco", "New York", "Boston", "Los Angeles", "Oakland"}},
				"customer_type": {columnType: "enum", values: []string{"employee", "customer"}},
			},
		},
	})

	schema := &fivetransdk.SchemaSelection{
		Included:   true,
		SchemaName: "Customers",
	}
	table := &fivetransdk.TableSelection{
		TableName: "customers",
		Included:  true,
		Columns:   map[string]bool{},
	}

	for _, f := range rows.Fields {
		table.Columns[f.Name] = true
	}

	for i := 0; i < 3; i++ {
		err = l.Record(rows, schema, table, lib.OpType_Insert)
		assert.NoError(t, err)
		assert.NotNil(t, tl.lastResponse)
	}

	operation := tl.lastResponse

	operationRecord, ok := operation.Operation.(*fivetransdk.UpdateResponse_Record)
	assert.Truef(t, ok, "recordResponse Operation is not of type %s", "UpdateResponse_Record")

	assert.Equal(t, fivetransdk.RecordType_UPSERT, operationRecord.Record.Type)
	data := operationRecord.Record.Data
	assert.NotNil(t, data)

	assert.Equal(t, "string:\"customer-2@customer.com\"", data["email"].String())
	assert.Equal(t, "json:\"San Francisco,New York\"", data["locations"].String())
	assert.Equal(t, "string:\"employee\"", data["customer_type"].String())
}

func TestCanSerializeIndexedEnumsAndSets(t *testing.T) {
	fivetranSchema := fivetransdk.Schema{
		Name: "Customers",
		Tables: []*fivetransdk.Table{
			{
				Name: "customers",
				Columns: []*fivetransdk.Column{
					{Name: "email", Type: fivetransdk.DataType_STRING},
					{Name: "locations", Type: fivetransdk.DataType_JSON},
					{Name: "customer_type", Type: fivetransdk.DataType_STRING},
				},
			},
		},
	}

	indexEnumValue, err := sqltypes.NewValue(querypb.Type_ENUM, []byte("1"))
	assert.NoError(t, err)
	indexSetValue, err := sqltypes.NewValue(querypb.Type_SET, []byte("24")) // 24 is decimal conversion of 11000 in binary
	assert.NoError(t, err)
	rows := &sqltypes.Result{
		Fields: []*querypb.Field{
			{
				Name:         "email",
				Type:         querypb.Type_VARCHAR,
				ColumnLength: 21,
				Charset:      63,
				Flags:        32928,
			},
			{
				Name:  "locations",
				Type:  querypb.Type_SET,
				Flags: 32928,
			},
			{
				Name:  "customer_type",
				Type:  querypb.Type_ENUM,
				Flags: 32928,
			},
		},
		Rows: [][]sqltypes.Value{
			// SET and ENUM values appear as their indices during replication
			{sqltypes.NewVarChar("customer@customer.com"), indexSetValue, indexEnumValue},
		},
	}

	tl := &testLogSender{}
	l := NewSchemaAwareSerializer(tl, "", true, &fivetransdk.SchemaList{Schemas: []*fivetransdk.Schema{&fivetranSchema}}, map[string]map[string]map[string]ValueMap{
		"Customers": {
			"customers": {
				"locations":     {columnType: "set", values: []string{"San Francisco", "New York", "Boston", "Los Angeles", "Oakland"}},
				"customer_type": {columnType: "enum", values: []string{"employee", "customer"}},
			},
		},
	})

	schema := &fivetransdk.SchemaSelection{
		Included:   true,
		SchemaName: "Customers",
	}
	table := &fivetransdk.TableSelection{
		TableName: "customers",
		Included:  true,
		Columns:   map[string]bool{},
	}

	for _, f := range rows.Fields {
		table.Columns[f.Name] = true
	}

	for i := 0; i < 3; i++ {
		err = l.Record(rows, schema, table, lib.OpType_Insert)
		assert.NoError(t, err)
		assert.NotNil(t, tl.lastResponse)
	}

	operation := tl.lastResponse

	operationRecord, ok := operation.Operation.(*fivetransdk.UpdateResponse_Record)
	assert.Truef(t, ok, "recordResponse Operation is not of type %s", "UpdateResponse_Record")

	assert.Equal(t, fivetransdk.RecordType_UPSERT, operationRecord.Record.Type)
	data := operationRecord.Record.Data
	assert.NotNil(t, data)

	assert.Equal(t, "string:\"customer@customer.com\"", data["email"].String())
	assert.Equal(t, "json:\"Los Angeles,Oakland\"", data["locations"].String())
	assert.Equal(t, "string:\"employee\"", data["customer_type"].String())
}

func TestCanSerializeNulLValues(t *testing.T) {
	row, s, err := generateTestRecord("PhaniRaj")
	require.NoError(t, err)
	row.Rows = [][]sqltypes.Value{
		{
			sqltypes.NULL,
			sqltypes.NULL,
			sqltypes.NULL,
			sqltypes.NULL,
			sqltypes.NULL,
			sqltypes.NULL,
			sqltypes.NULL,
			sqltypes.NULL,
			sqltypes.NULL,
			sqltypes.NULL,
			sqltypes.NULL,
			sqltypes.NULL,
			sqltypes.NULL,
			sqltypes.NULL,
			sqltypes.NULL,
			sqltypes.NULL,
			sqltypes.NULL,
			sqltypes.NULL,
			sqltypes.NULL,
			sqltypes.NULL,
		},
	}

	tl := &testLogSender{}
	l := NewSchemaAwareSerializer(tl, "", false, &fivetransdk.SchemaList{Schemas: []*fivetransdk.Schema{s}}, map[string]map[string]map[string]ValueMap{})
	schema := &fivetransdk.SchemaSelection{
		Included:   true,
		SchemaName: s.Name,
	}
	table := &fivetransdk.TableSelection{
		TableName: "Customers",
		Included:  true,
		Columns:   map[string]bool{},
	}

	for _, f := range row.Fields {
		table.Columns[f.Name] = true
	}

	for i := 0; i < 3; i++ {
		err = l.Record(row, schema, table, lib.OpType_Delete)
		assert.NoError(t, err)
		assert.NotNil(t, tl.lastResponse)
	}

	operation := tl.lastResponse
	operationRecord, ok := operation.Operation.(*fivetransdk.UpdateResponse_Record)
	assert.Truef(t, ok, "recordResponse Operation is not of type %s", "UpdateResponse_Record")

	assert.Equal(t, fivetransdk.RecordType_DELETE, operationRecord.Record.Type)
	data := operationRecord.Record.Data
	assert.NotNil(t, data)
	assert.Equal(t, 2, len(data), "should serialize only primary keys for deleted rows")
	for _, value := range data {
		inner := value.Inner
		assert.IsType(t, &fivetransdk.ValueType_Null{}, inner)
		assert.True(t, inner.(*fivetransdk.ValueType_Null).Null)
	}
}

func TestCanSerializeDelete(t *testing.T) {
	row, s, err := generateTestRecord("PhaniRaj")
	require.NoError(t, err)
	tl := &testLogSender{}
	l := NewSchemaAwareSerializer(tl, "", false, &fivetransdk.SchemaList{Schemas: []*fivetransdk.Schema{s}}, map[string]map[string]map[string]ValueMap{})

	schema := &fivetransdk.SchemaSelection{
		Included:   true,
		SchemaName: s.Name,
	}
	table := &fivetransdk.TableSelection{
		TableName: "Customers",
		Included:  true,
		Columns:   map[string]bool{},
	}

	for _, f := range row.Fields {
		table.Columns[f.Name] = true
	}

	for i := 0; i < 3; i++ {
		err = l.Record(row, schema, table, lib.OpType_Delete)
		assert.NoError(t, err)
		assert.NotNil(t, tl.lastResponse)
	}

	operation := tl.lastResponse

	operationRecord, ok := operation.Operation.(*fivetransdk.UpdateResponse_Record)
	assert.Truef(t, ok, "recordResponse Operation is not of type %s", "UpdateResponse_Record")

	assert.Equal(t, fivetransdk.RecordType_DELETE, operationRecord.Record.Type)
	data := operationRecord.Record.Data
	assert.NotNil(t, data)
	assert.Equal(t, 2, len(data), "should serialize only primary keys for deleted rows")
	assert.Equal(t, int32(123), data["customer_id"].GetInt())
	assert.Equal(t, "string:\"PhaniRaj\"", data["name"].String())
}

func TestCanSerializeUpdate(t *testing.T) {
	before, s, err := generateTestRecord("PhaniRaj")

	require.NoError(t, err)
	tl := &testLogSender{}
	l := NewSchemaAwareSerializer(tl, "", false, &fivetransdk.SchemaList{Schemas: []*fivetransdk.Schema{s}}, map[string]map[string]map[string]ValueMap{})

	schema := &fivetransdk.SchemaSelection{
		Included:   true,
		SchemaName: s.Name,
	}
	table := &fivetransdk.TableSelection{
		TableName: "Customers",
		Included:  true,
		Columns:   map[string]bool{},
	}

	for _, f := range before.Fields {
		table.Columns[f.Name] = true
	}

	after, _, err := generateTestRecord("YayavaramNarasimha")
	assert.NoError(t, err)

	for i := 0; i < 3; i++ {
		err = l.Update(&lib.UpdatedRow{
			Before: before,
			After:  after,
		}, schema, table)

		assert.NoError(t, err)
		assert.NotNil(t, tl.lastResponse)
	}

	operation := tl.lastResponse

	operationRecord, ok := operation.Operation.(*fivetransdk.UpdateResponse_Record)
	assert.Truef(t, ok, "recordResponse Operation is not of type %s", "UpdateResponse_Record")

	assert.Equal(t, fivetransdk.RecordType_UPDATE, operationRecord.Record.Type)
	data := operationRecord.Record.Data
	assert.NotNil(t, data)
	assert.Equal(t, 2, len(data))
	assert.Equal(t, int32(123), data["customer_id"].GetInt())
	assert.Equal(t, "string:\"YayavaramNarasimha\"", data["name"].String())
}

func TestCanSerializeTruncate(t *testing.T) {
	_, s, err := generateTestRecord("PhaniRaj")
	assert.NoError(t, err)
	tl := &testLogSender{}
	l := NewSchemaAwareSerializer(tl, "", false, &fivetransdk.SchemaList{Schemas: []*fivetransdk.Schema{s}}, map[string]map[string]map[string]ValueMap{})

	schema := &fivetransdk.SchemaSelection{
		Included:   true,
		SchemaName: s.Name,
	}
	table := &fivetransdk.TableSelection{
		TableName: "Customers",
		Included:  true,
		Columns:   map[string]bool{},
	}

	for i := 0; i < 3; i++ {
		err = l.Truncate(schema, table)

		assert.NoError(t, err)
		assert.NotNil(t, tl.lastResponse)
	}

	operation := tl.lastResponse

	operationRecord, ok := operation.Operation.(*fivetransdk.UpdateResponse_Record)
	assert.Truef(t, ok, "recordResponse Operation is not of type %s", "UpdateResponse_Record")

	assert.Equal(t, fivetransdk.RecordType_TRUNCATE, operationRecord.Record.Type)
	assert.Nil(t, operationRecord.Record.Data)
}

func generateTestRecord(name string) (*sqltypes.Result, *fivetransdk.Schema, error) {
	notes, err := sqltypes.NewValue(querypb.Type_TEXT, []byte("Something great comes this way"))
	if err != nil {
		return nil, nil, err
	}
	decimal, err := sqltypes.NewValue(querypb.Type_DECIMAL, []byte("156.123"))
	if err != nil {
		return nil, nil, err
	}
	profilePic, err := sqltypes.NewValue(querypb.Type_BINARY, []byte("profiles/phanatic.jpg"))
	if err != nil {
		return nil, nil, err
	}
	siteMap, err := sqltypes.NewValue(querypb.Type_JSON, []byte("{'home': 'phanatic.dev'}"))
	if err != nil {
		return nil, nil, err
	}
	floatValue, err := sqltypes.NewValue(querypb.Type_FLOAT32, []byte("123.456"))
	if err != nil {
		return nil, nil, err
	}
	enumValue, err := sqltypes.NewValue(querypb.Type_ENUM, []byte("enum_value"))
	if err != nil {
		return nil, nil, err
	}
	timestamp := "2006-01-02 15:04:05"
	row := &sqltypes.Result{
		Fields: []*querypb.Field{
			{
				Name:         "customer_id",
				Type:         querypb.Type_INT32,
				ColumnLength: 21,
				Charset:      63,
				Flags:        32928,
			},
			{
				Name:         "name",
				Type:         querypb.Type_VARCHAR,
				ColumnLength: 21,
				Charset:      63,
				Flags:        32928,
			},
			{
				Name:         "first_name",
				Type:         querypb.Type_VARCHAR,
				ColumnLength: 21,
				Charset:      63,
				Flags:        32928,
			},
			{
				Name:         "middle_name",
				Type:         querypb.Type_VARCHAR,
				ColumnLength: 21,
				Charset:      63,
				Flags:        32928,
			},
			{
				Name:         "last_name",
				Type:         querypb.Type_VARCHAR,
				ColumnLength: 21,
				Charset:      63,
				Flags:        32928,
			},
			{
				Name:  "is_deleted",
				Type:  querypb.Type_INT8,
				Flags: uint32(querypb.Flag_ISINTEGRAL),
			},
			{
				Name:    "notes",
				Type:    querypb.Type_TEXT,
				Charset: 63,
				Flags:   32928,
			},
			{
				Name:    "decimal",
				Type:    querypb.Type_DECIMAL,
				Charset: 63,
				Flags:   32928,
			},
			{
				Name:  "profile_pic",
				Type:  querypb.Type_BINARY,
				Flags: 32928,
			},
			{
				Name:  "header_pic",
				Type:  querypb.Type_BINARY,
				Flags: 32928,
			},
			{
				Name:  "footer_pic",
				Type:  querypb.Type_BINARY,
				Flags: 32928,
			},
			{
				Name:  "sitemap",
				Type:  querypb.Type_JSON,
				Flags: 32928,
			},
			{
				Name:  "long_value",
				Type:  querypb.Type_INT64,
				Flags: 32928,
			},
			{
				Name:  "double_value",
				Type:  querypb.Type_FLOAT64,
				Flags: 32928,
			},
			{
				Name:  "float_value",
				Type:  querypb.Type_FLOAT32,
				Flags: 32928,
			},
			{
				Name:  "date_value",
				Type:  querypb.Type_DATE,
				Flags: 32928,
			},
			{
				Name:  "timestamp_value",
				Type:  querypb.Type_TIMESTAMP,
				Flags: 32928,
			},
			{
				Name:  "datetime_value",
				Type:  querypb.Type_DATETIME,
				Flags: 32928,
			},
			{
				Name:  "tiny_int_as_bool_value",
				Type:  querypb.Type_INT8,
				Flags: 32928,
			},
			{
				Name:  "enum_value",
				Type:  querypb.Type_ENUM,
				Flags: 32928,
			},
		},
		Rows: [][]sqltypes.Value{
			{
				sqltypes.NewInt32(123),
				sqltypes.NewVarChar(name),
				sqltypes.NewVarChar("PhaniRaj"),
				sqltypes.NewVarChar("PhaniRaj"),
				sqltypes.NewVarChar("PhaniRaj"),
				sqltypes.NewInt8(0),
				notes,
				decimal,
				profilePic,
				profilePic,
				profilePic,
				siteMap,
				sqltypes.NewInt64(math.MaxInt64),
				sqltypes.NewFloat64(math.MaxFloat64),
				floatValue,
				sqltypes.NewDate("2004-12-12"),
				sqltypes.NewTimestamp(timestamp),
				sqltypes.NewDatetime("2021-01-19 03:14:07.999999"),
				sqltypes.NewInt32(1),
				enumValue,
			},
		},
	}
	return row, &fivetransdk.Schema{
		Name: "sample",
		Tables: []*fivetransdk.Table{
			{
				Name: "Customers",
				Columns: []*fivetransdk.Column{
					{
						Name:       "customer_id",
						Type:       fivetransdk.DataType_INT,
						PrimaryKey: true,
					},
					{
						Name:       "name",
						Type:       fivetransdk.DataType_STRING,
						PrimaryKey: true,
					},
					{
						Name: "first_name",
						Type: fivetransdk.DataType_STRING,
					},
					{
						Name: "last_name",
						Type: fivetransdk.DataType_STRING,
					},
					{
						Name: "middle_name",
						Type: fivetransdk.DataType_STRING,
					},
					{
						Name: "is_deleted",
						Type: fivetransdk.DataType_BOOLEAN,
					},
					{
						Name: "notes",
						Type: fivetransdk.DataType_STRING,
					},
					{
						Name: "decimal",
						Type: fivetransdk.DataType_DECIMAL,
					},
					{
						Name: "profile_pic",
						Type: fivetransdk.DataType_BINARY,
					},
					{
						Name: "header_pic",
						Type: fivetransdk.DataType_BINARY,
					},
					{
						Name: "footer_pic",
						Type: fivetransdk.DataType_BINARY,
					},
					{
						Name: "sitemap",
						Type: fivetransdk.DataType_JSON,
					},
					{
						Name: "long_value",
						Type: fivetransdk.DataType_LONG,
					},
					{
						Name: "double_value",
						Type: fivetransdk.DataType_DOUBLE,
					},
					{
						Name: "float_value",
						Type: fivetransdk.DataType_FLOAT,
					},
					{
						Name: "date_value",
						Type: fivetransdk.DataType_NAIVE_DATE,
					},
					{
						Name: "timestamp_value",
						Type: fivetransdk.DataType_UTC_DATETIME,
					},
					{
						Name: "datetime_value",
						Type: fivetransdk.DataType_NAIVE_DATETIME,
					},
					{
						Name: "tiny_int_as_bool_value",
						Type: fivetransdk.DataType_BOOLEAN,
					},
					{
						Name: "enum_value",
						Type: fivetransdk.DataType_STRING,
					},
				},
			},
		},
	}, err
}

func TestCanSkipColumns(t *testing.T) {
	row := &sqltypes.Result{
		Fields: []*querypb.Field{
			{
				Name:         "customer_id",
				Type:         querypb.Type_INT32,
				ColumnLength: 21,
				Charset:      63,
				Flags:        32928,
			},
			{
				Name:         "name",
				Type:         querypb.Type_VARCHAR,
				ColumnLength: 21,
				Charset:      63,
				Flags:        32928,
			},
		},
		Rows: [][]sqltypes.Value{
			{
				sqltypes.NewInt32(123),
				sqltypes.NewVarChar("PhaniRaj"),
			},
		},
	}

	tl := &testLogSender{}
	l := NewSchemaAwareSerializer(tl, "", false, &fivetransdk.SchemaList{Schemas: []*fivetransdk.Schema{
		{
			Name: "SalesDB",
			Tables: []*fivetransdk.Table{
				{
					Name: "Customers",
					Columns: []*fivetransdk.Column{
						{
							Name: "customer_id",
							Type: fivetransdk.DataType_INT,
						},
						{
							Name: "name",
							Type: fivetransdk.DataType_STRING,
						},
					},
				},
			},
		},
	}},
		map[string]map[string]map[string]ValueMap{})

	schema := &fivetransdk.SchemaSelection{
		Included:   true,
		SchemaName: "SalesDB",
	}
	table := &fivetransdk.TableSelection{
		TableName: "Customers",
		Included:  true,
		Columns: map[string]bool{
			"customer_id": true,
			"name":        false,
		},
	}

	err := l.Record(row, schema, table, 0)
	assert.NoError(t, err)
	assert.NotNil(t, tl.lastResponse)

	operation := tl.lastResponse

	operationRecord, ok := operation.Operation.(*fivetransdk.UpdateResponse_Record)
	assert.Truef(t, ok, "recordResponse Operation is not of type %s", "UpdateResponse_Record")

	data := operationRecord.Record.Data
	assert.NotNil(t, data)

	assert.Equal(t, int32(123), data["customer_id"].GetInt())
	_, found := data["name"]
	assert.False(t, found, "should not include unselected column in output")
}

func BenchmarkRecordSerialization_Serializer(b *testing.B) {
	row, s, err := generateTestRecord("PhaniRaj")
	if err != nil {
		panic(err.Error())
	}

	tl := &testLogSender{}
	l := NewSchemaAwareSerializer(tl, "", false, &fivetransdk.SchemaList{
		Schemas: []*fivetransdk.Schema{
			s,
		},
	},
		map[string]map[string]map[string]ValueMap{})

	schema := &fivetransdk.SchemaSelection{
		SchemaName: "SalesDB",
	}
	table := &fivetransdk.TableSelection{
		TableName: "Customers",
	}

	for n := 0; n < b.N; n++ {
		err := l.Record(row, schema, table, 0)
		if err != nil {
			b.Fatalf("failed with %v", err.Error())
		}
	}
}

func TestRecordReturnsRowSerializationError(t *testing.T) {
	s := &fivetransdk.Schema{
		Name: "prod_main",
		Tables: []*fivetransdk.Table{{
			Name: "events",
			Columns: []*fivetransdk.Column{
				{Name: "id", Type: fivetransdk.DataType_LONG, PrimaryKey: true},
				{Name: "happened_on", Type: fivetransdk.DataType_NAIVE_DATE},
			},
		}},
	}
	row := &sqltypes.Result{
		Fields: []*querypb.Field{
			{Name: "id", Type: querypb.Type_INT64},
			{Name: "happened_on", Type: querypb.Type_DATE, ColumnType: "date"},
		},
		Rows: [][]sqltypes.Value{{sqltypes.NewInt64(42), sqltypes.MakeTrusted(querypb.Type_DATE, []byte("2024-13-45"))}},
	}
	l := NewSchemaAwareSerializer(&testLogSender{}, "", false, &fivetransdk.SchemaList{Schemas: []*fivetransdk.Schema{s}}, map[string]map[string]map[string]ValueMap{})
	err := l.Record(row,
		&fivetransdk.SchemaSelection{Included: true, SchemaName: "prod_main"},
		&fivetransdk.TableSelection{Included: true, TableName: "events", Columns: map[string]bool{"id": true, "happened_on": true}},
		lib.OpType_Insert)
	var rse *RowSerializationError
	require.ErrorAs(t, err, &rse)
	assert.Equal(t, "happened_on", rse.Column)
	assert.Equal(t, "date", rse.ColumnType)
	assert.Equal(t, "id=42", rse.PrimaryKey)
	assert.Equal(t, codes.Internal, status.Code(err))
	// Neither the value nor the primary key value is in the error text, which
	// ends up in sync errors and connector logs.
	assert.NotContains(t, err.Error(), "2024-13-45")
	assert.NotContains(t, err.Error(), "42")
}

// Partial-zero DATE/DATETIME values are not converted; they raise a
// RowSerializationError, which the sync handler turns into the value Task.
func TestPartialZeroDatesRaiseRowSerializationError(t *testing.T) {
	for _, tc := range []struct {
		name, colType string
		fivetranType  fivetransdk.DataType
		vitessType    querypb.Type
		value         string
	}{
		{"partial zero date", "date", fivetransdk.DataType_NAIVE_DATE, querypb.Type_DATE, "2024-00-15"},
		{"zero year and month", "date", fivetransdk.DataType_NAIVE_DATE, querypb.Type_DATE, "0000-00-05"},
		{"partial zero datetime", "datetime", fivetransdk.DataType_NAIVE_DATETIME, querypb.Type_DATETIME, "2024-05-00 10:00:00"},
		{"zero year and month datetime", "datetime", fivetransdk.DataType_NAIVE_DATETIME, querypb.Type_DATETIME, "0000-00-05 10:11:12"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := &fivetransdk.Schema{
				Name: "prod_main",
				Tables: []*fivetransdk.Table{{
					Name: "events",
					Columns: []*fivetransdk.Column{
						{Name: "id", Type: fivetransdk.DataType_LONG, PrimaryKey: true},
						{Name: "happened", Type: tc.fivetranType},
					},
				}},
			}
			row := &sqltypes.Result{
				Fields: []*querypb.Field{
					{Name: "id", Type: querypb.Type_INT64},
					{Name: "happened", Type: tc.vitessType, ColumnType: tc.colType},
				},
				Rows: [][]sqltypes.Value{{sqltypes.NewInt64(4242), sqltypes.MakeTrusted(tc.vitessType, []byte(tc.value))}},
			}
			sender := &testLogSender{}
			l := NewSchemaAwareSerializer(sender, "", false, &fivetransdk.SchemaList{Schemas: []*fivetransdk.Schema{s}}, map[string]map[string]map[string]ValueMap{})
			err := l.Record(row,
				&fivetransdk.SchemaSelection{Included: true, SchemaName: "prod_main"},
				&fivetransdk.TableSelection{Included: true, TableName: "events", Columns: map[string]bool{"id": true, "happened": true}},
				lib.OpType_Insert)
			var rse *RowSerializationError
			require.ErrorAs(t, err, &rse)
			assert.Equal(t, "happened", rse.Column)
			assert.Equal(t, tc.colType, rse.ColumnType)
			assert.Equal(t, "id=4242", rse.PrimaryKey)
			assert.NotContains(t, err.Error(), tc.value)
			assert.NotContains(t, err.Error(), "4242")

			task := serializationTaskMessage(err, "prod_main", "events", false)
			assert.Equal(t, `Sync stopped: column "happened" (MySQL type `+tc.colType+`) of table "events" in PlanetScale keyspace "prod_main" `+
				`has a value that can't be converted for Fivetran. Find values that are incompatible with the datatype.`, task)
			assert.NotContains(t, task, tc.value)
			assert.NotContains(t, task, "4242")
		})
	}
}

// Zero DATE/DATETIME values load as NULL, or as the epoch in a primary key.
// Zero TIMESTAMP values always load as the epoch (see #117).
func TestZeroDatesLoadAsNullOrEpoch(t *testing.T) {
	null := &fivetransdk.ValueType{Inner: &fivetransdk.ValueType_Null{Null: true}}
	epoch := timestamppb.New(time.Unix(0, 0))
	epochDate := &fivetransdk.ValueType{Inner: &fivetransdk.ValueType_NaiveDate{NaiveDate: epoch}}
	epochDatetime := &fivetransdk.ValueType{Inner: &fivetransdk.ValueType_NaiveDatetime{NaiveDatetime: epoch}}
	epochTimestamp := &fivetransdk.ValueType{Inner: &fivetransdk.ValueType_UtcDatetime{UtcDatetime: epoch}}

	for _, tc := range []struct {
		name         string
		fivetranType fivetransdk.DataType
		vitessType   querypb.Type
		value        string
		primaryKey   bool
		want         *fivetransdk.ValueType
	}{
		{"date", fivetransdk.DataType_NAIVE_DATE, querypb.Type_DATE, "0000-00-00", false, null},
		{"date primary key", fivetransdk.DataType_NAIVE_DATE, querypb.Type_DATE, "0000-00-00", true, epochDate},
		{"datetime", fivetransdk.DataType_NAIVE_DATETIME, querypb.Type_DATETIME, "0000-00-00 00:00:00", false, null},
		{"datetime primary key", fivetransdk.DataType_NAIVE_DATETIME, querypb.Type_DATETIME, "0000-00-00 00:00:00", true, epochDatetime},
		{"datetime(3) primary key", fivetransdk.DataType_NAIVE_DATETIME, querypb.Type_DATETIME, "0000-00-00 00:00:00.000", true, epochDatetime},
		{"timestamp", fivetransdk.DataType_UTC_DATETIME, querypb.Type_TIMESTAMP, "0000-00-00 00:00:00", false, epochTimestamp},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := &fivetransdk.Schema{
				Name: "prod_main",
				Tables: []*fivetransdk.Table{{
					Name:    "events",
					Columns: []*fivetransdk.Column{{Name: "happened", Type: tc.fivetranType, PrimaryKey: tc.primaryKey}},
				}},
			}
			row := &sqltypes.Result{
				Fields: []*querypb.Field{{Name: "happened", Type: tc.vitessType}},
				Rows:   [][]sqltypes.Value{{sqltypes.MakeTrusted(tc.vitessType, []byte(tc.value))}},
			}
			sender := &testLogSender{}
			l := NewSchemaAwareSerializer(sender, "", false, &fivetransdk.SchemaList{Schemas: []*fivetransdk.Schema{s}}, map[string]map[string]map[string]ValueMap{})
			err := l.Record(row,
				&fivetransdk.SchemaSelection{Included: true, SchemaName: "prod_main"},
				&fivetransdk.TableSelection{Included: true, TableName: "events", Columns: map[string]bool{"happened": true}},
				lib.OpType_Insert)
			require.NoError(t, err)
			record := sender.lastResponse.Operation.(*fivetransdk.UpdateResponse_Record).Record
			assert.Equal(t, tc.want, record.Data["happened"])
		})
	}
}
