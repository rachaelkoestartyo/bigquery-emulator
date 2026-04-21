package server_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"cloud.google.com/go/bigquery"
	"github.com/goccy/bigquery-emulator/server"
	"github.com/goccy/bigquery-emulator/types"
	"google.golang.org/api/option"
)

func TestRepeatedRecordInsertion(t *testing.T) {
	ctx := context.Background()

	bqServer, err := server.New(server.TempStorage)
	if err != nil {
		t.Fatal(err)
	}

	const (
		projectID = "test"
		datasetID = "test_dataset"
		tableID   = "account"
	)

	// Define the schema as described by the user
	project := types.NewProject(
		projectID,
		types.NewDataset(
			datasetID,
			types.NewTable(
				tableID,
				[]*types.Column{
					types.NewColumn("accountName", types.STRING, types.ColumnMode(types.RequiredMode)),
					types.NewColumn(
						"calculatedFields",
						types.STRUCT,
						types.ColumnFields(
							types.NewColumn("modifiedDate", types.TIMESTAMP, types.ColumnMode(types.RequiredMode)),
							types.NewColumn("name", types.STRING, types.ColumnMode(types.RequiredMode)),
							types.NewColumn("namespace", types.STRING, types.ColumnMode(types.RequiredMode)),
							types.NewColumn("value", types.STRING, types.ColumnMode(types.RequiredMode)),
						),
						types.ColumnMode(types.RepeatedMode),
					),
					types.NewColumn("id", types.STRING, types.ColumnMode(types.RequiredMode)),
					types.NewColumn("modifiedDate", types.TIMESTAMP, types.ColumnMode(types.RequiredMode)),
				},
				nil,
			),
		),
	)

	if err := bqServer.Load(server.StructSource(project)); err != nil {
		t.Fatal(err)
	}

	testServer := bqServer.TestServer()
	defer func() {
		testServer.Close()
		bqServer.Close()
	}()

	client, err := bigquery.NewClient(
		ctx,
		projectID,
		option.WithEndpoint(testServer.URL),
		option.WithoutAuthentication(),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	// Try to insert data using Inserter (tabledata.insertAll)
	t.Run("insert repeated record using Inserter", func(t *testing.T) {
		type CalculatedField struct {
			ModifiedDate time.Time `bigquery:"modifiedDate"`
			Name         string    `bigquery:"name"`
			Namespace    string    `bigquery:"namespace"`
			Value        string    `bigquery:"value"`
		}
		type AccountRow struct {
			AccountName      string            `bigquery:"accountName"`
			CalculatedFields []CalculatedField `bigquery:"calculatedFields"`
			ID               string            `bigquery:"id"`
			ModifiedDate     time.Time         `bigquery:"modifiedDate"`
		}

		now := time.Date(2026, 4, 21, 10, 0, 0, 0, time.UTC)
		row := &AccountRow{
			AccountName: "test-account",
			CalculatedFields: []CalculatedField{
				{
					ModifiedDate: now,
					Name:         "calc1",
					Namespace:    "ns1",
					Value:        "val1",
				},
			},
			ID:           "acc-1",
			ModifiedDate: now,
		}

		inserter := client.Dataset(datasetID).Table(tableID).Inserter()
		if err := inserter.Put(ctx, []*AccountRow{row}); err != nil {
			t.Fatalf("failed to insert row: %v", err)
		}

		// Query back the data
		query := client.Query(fmt.Sprintf("SELECT * FROM `%s.%s` WHERE id = 'acc-1'", datasetID, tableID))
		it, err := query.Read(ctx)
		if err != nil {
			t.Fatalf("failed to read data: %v", err)
		}

		var resultRow AccountRow
		if err := it.Next(&resultRow); err != nil {
			t.Fatalf("failed to get next row: %v", err)
		}

		if !resultRow.ModifiedDate.Equal(row.ModifiedDate) {
			t.Errorf("ModifiedDate mismatch: got %v, want %v", resultRow.ModifiedDate, row.ModifiedDate)
		}

		if len(resultRow.CalculatedFields) != 1 {
			t.Fatalf("CalculatedFields length mismatch: got %d, want 1", len(resultRow.CalculatedFields))
		}

		calc := resultRow.CalculatedFields[0]
		if !calc.ModifiedDate.Equal(row.CalculatedFields[0].ModifiedDate) {
			t.Errorf("CalculatedField.ModifiedDate mismatch: got %v, want %v", calc.ModifiedDate, row.CalculatedFields[0].ModifiedDate)
		}
		if calc.Name != "calc1" {
			t.Errorf("CalculatedField.Name mismatch: got %q, want %q", calc.Name, "calc1")
		}
		if calc.Value != "val1" {
			t.Errorf("CalculatedField.Value mismatch: got %q, want %q", calc.Value, "val1")
		}
	})
}
