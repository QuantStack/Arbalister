import "jest-canvas-mock";

import {
  DateDay,
  DateMillisecond,
  Dictionary,
  Int32,
  Table,
  TimestampMicrosecond,
  TimestampMillisecond,
  TimestampNanosecond,
  TimestampSecond,
  vectorFromArray,
} from "apache-arrow";

import { ArrowModel } from "../model";
import { fetchStats, fetchTable } from "../requests";
import type { FileInfo, FileReadOptions } from "../file-options";

jest.mock("../requests");

const NOON = Date.UTC(2024, 0, 31, 12, 30, 5);

const TABLE = new Table({
  day: vectorFromArray([new Date(NOON), new Date(-1), null], new DateDay()),
  dayMs: vectorFromArray([new Date(Date.UTC(1850, 4, 1)), null, null], new DateMillisecond()),
  second: vectorFromArray([NOON, 0, null], new TimestampSecond()),
  milli: vectorFromArray([NOON + 7, -1, null], new TimestampMillisecond()),
  micro: vectorFromArray([NOON + 7.25, NOON, null], new TimestampMicrosecond()),
  nano: vectorFromArray([-0.000001, 0.999999, null], new TimestampNanosecond()),
  dictionary: vectorFromArray(
    [new Date(NOON), null, null],
    new Dictionary(new DateDay(), new Int32()),
  ),
  zoned: vectorFromArray([NOON, null, null], new TimestampSecond("Europe/Paris")),
  count: vectorFromArray([1, 2, null]),
});

describe("ArrowModel dates", () => {
  let model: ArrowModel;

  beforeAll(async () => {
    (fetchTable as jest.Mock).mockResolvedValue(TABLE);
    (fetchStats as jest.Mock).mockResolvedValue({
      num_rows: TABLE.numRows,
      num_cols: TABLE.numCols,
      schema: TABLE.schema,
    });
    model = new ArrowModel(
      { path: "dates.parquet", nullRepr: "null" },
      {} as FileReadOptions,
      {} as FileInfo,
    );
    await model.ready;
  });

  const column = (name: string) => {
    const index = TABLE.schema.fields.findIndex((field) => field.name === name);
    return [0, 1, 2].map((row) => model.data("body", row, index));
  };

  it.each([
    ["day", ["2024-01-31", "1969-12-31", "null"]],
    ["dayMs", ["1850-05-01", "null", "null"]],
    ["second", ["2024-01-31T12:30:05.000", "1970-01-01T00:00:00.000", "null"]],
    ["milli", ["2024-01-31T12:30:05.007", "1969-12-31T23:59:59.999", "null"]],
    ["micro", ["2024-01-31T12:30:05.007250", "2024-01-31T12:30:05.000", "null"]],
    ["nano", ["1970-01-01T00:00:00.000", "1970-01-01T00:00:00.001", "null"]],
    ["dictionary", ["2024-01-31", "null", "null"]],
    ["zoned", ["2024-01-31T12:30:05.000Z", "null", "null"]],
    ["count", ["1", "2", "null"]],
  ])("shows column %s in ISO form", (name, expected) => {
    expect(column(name)).toEqual(expected);
  });
});
