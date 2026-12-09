# frozen_string_literal: true

require_relative "spec_helper"

# DuckDB casts a plain string literal to BLOB byte for byte, so a BLOB literal must
# carry the bytes themselves ('\x00\xFF'::BLOB), not their hex digits ('00ff'),
# which DuckDB would store as the four bytes "00ff".
class BlobLiteralSqlTest < SequelDuckDBTest::TestCase
  def test_blob_literal_escapes_every_byte
    assert_equal %('\\x00\\x01\\xFF'::BLOB), mock_db.literal(Sequel.blob("\x00\x01\xFF".b))
  end

  def test_binary_string_literal_is_a_blob
    assert_equal %('\\x41\\x27\\x5C'::BLOB), mock_db.literal("A'\\".b)
  end

  def test_empty_blob_literal
    assert_equal "''::BLOB", mock_db.literal(Sequel.blob("".b))
  end
end

class BlobRoundTripTest < SequelDuckDBTest::TestCase
  # Null bytes, high bytes, a quote, a backslash, a newline, and bytes that are
  # themselves hex digits, which a hex-text literal hides.
  DATA = "\x00\x01\xFF'\\\nAB09".b

  def setup
    super
    @db = create_db
    @db.create_table(:files) do
      Integer :id
      File :data
    end
  end

  def test_blob_round_trips_its_bytes
    @db[:files].insert(id: 1, data: Sequel.blob(DATA))

    assert_equal DATA, @db[:files].where(id: 1).get(:data)
  end

  def test_binary_string_round_trips_its_bytes
    @db[:files].insert(id: 1, data: DATA)

    assert_equal DATA, @db[:files].where(id: 1).get(:data)
  end

  def test_empty_blob_round_trips
    @db[:files].insert(id: 1, data: Sequel.blob("".b))

    assert_equal "".b, @db[:files].where(id: 1).get(:data)
  end

  def test_blob_stores_its_length_in_bytes
    @db[:files].insert(id: 1, data: Sequel.blob(DATA))

    assert_equal DATA.bytesize, @db[:files].where(id: 1).get(Sequel.function(:octet_length, :data))
  end

  def test_where_matches_a_stored_blob
    @db[:files].insert(id: 1, data: Sequel.blob(DATA))
    @db[:files].insert(id: 2, data: Sequel.blob("other".b))

    assert_equal [ 1 ], @db[:files].where(data: Sequel.blob(DATA)).select_map(:id)
  end

  # A row that DuckDB wrote itself, so it does not depend on the adapter's literal.
  def test_where_matches_a_blob_that_duckdb_wrote
    @db.run(%(INSERT INTO files VALUES (1, from_hex('#{DATA.unpack1("H*")}'))))

    assert_equal [ 1 ], @db[:files].where(data: Sequel.blob(DATA)).select_map(:id)
  end

  def test_multi_insert_round_trips_blobs
    rows = [ DATA, "\xFE\xFD".b ]
    @db[:files].multi_insert(rows.each_with_index.map { |bytes, i| { id: i, data: Sequel.blob(bytes) } })

    assert_equal rows, @db[:files].order(:id).select_map(:data)
  end

  def test_model_blob_column_round_trips
    model = Class.new(Sequel::Model(@db[:files]))
    model.unrestrict_primary_key
    model.create(id: 1, data: DATA)

    assert_equal DATA, model.first.data
  end
end
