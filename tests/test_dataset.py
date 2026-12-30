from datetime import datetime,timezone
from decimal import Decimal
from pathlib import Path
import copy,json,tempfile,unittest
import pyarrow as pa
import pyarrow.parquet as pq
import dataset

ROOT=Path(dataset.__file__).parent


class DatasetTests(unittest.TestCase):
    def setUp(self):
        self.good={'item_id':'ITEM-201','name':'Original fixture','unit_price':'0.10','currency':'USD','stock_count':'2','available_at':None}
        self.tmp=tempfile.TemporaryDirectory();self.addCleanup(self.tmp.cleanup);self.base=Path(self.tmp.name)

    def test_fixed_schema_exact_decimal_and_explicit_null(self):
        result=dataset.convert(self.good)
        self.assertEqual(result['unit_price'],Decimal('0.10'));self.assertEqual(result['stock_count'],2);self.assertIsNone(result['available_at'])
        self.assertEqual(dataset.SCHEMA.field('unit_price').type,pa.decimal128(12,2))

    def test_missing_nullable_field_is_rejected(self):
        del self.good['available_at']
        with self.assertRaises(ValueError):dataset.convert(self.good)

    def test_no_silent_decimal_rounding(self):
        for value in ['1.234','1e2','-1','NaN','10000000000.00',True,0.1]:
            self.good['unit_price']=value
            with self.subTest(value=value),self.assertRaises(ValueError):dataset.convert(self.good)

    def test_decimal_precision_boundary(self):
        self.good['unit_price']='9999999999.99'
        self.assertEqual(dataset.convert(self.good)['unit_price'],Decimal('9999999999.99'))

    def test_stock_range(self):
        for value in ['-1','1000001','2.0','02',True]:
            self.good['stock_count']=value
            with self.subTest(value=value),self.assertRaises(ValueError):dataset.convert(self.good)

    def test_utc_conversion_preserves_instant(self):
        a=dataset.utc_time('2026-12-30T03:00:00.123456+02:00')
        self.assertEqual(a,datetime(2026,12,30,1,0,0,123456,tzinfo=timezone.utc))

    def test_ambiguous_timestamp_precision_and_overflow_rejected(self):
        for text in ['2026-12-30','2026-12-30T00:00:00','2026-12-30T00:00:00.1234567Z','2026-02-30T00:00:00Z','0001-01-01T00:00:00+02:00']:
            with self.subTest(text=text),self.assertRaises((ValueError,OverflowError)):dataset.utc_time(text)

    def test_currency_not_inferred(self):
        self.good['currency']='EUR'
        with self.assertRaises(ValueError):dataset.convert(self.good)

    def test_duplicate_fields_not_silently_selected(self):
        record=dataset.parse_records('<article class="record"><span data-field="name">first</span><span data-field="name">second</span></article>')[0]
        self.assertIn('duplicate_field:name',record['parse_issues'])

    def test_nonempty_null_marker_rejected(self):
        record=dataset.parse_records('<article class="record"><span data-field="available_at" data-null="true">unknown</span></article>')[0]
        self.assertIn('invalid_null_marker:available_at',record['parse_issues'])

    def test_original_demo_round_trip_and_row_groups(self):
        out=self.base/'demo';report=dataset.build(ROOT/'fixtures/manifest.json',out)
        self.assertEqual(report['summary'],{'observations':2,'candidates':8,'accepted':3,'rejected':5,'withheld_pages':1,'row_groups':2})
        table=dataset.validate_parquet(out/'records.parquet')
        self.assertEqual(table['unit_price'].to_pylist(),[Decimal('12.30'),Decimal('0.10'),Decimal('9999999999.99')])
        self.assertEqual(table['available_at'].null_count,1)
        self.assertFalse(report['complete_input']);self.assertTrue(report['schema_round_trip']);self.assertTrue(report['value_round_trip'])

    def test_duplicate_identifiers_reject_every_occurrence(self):
        out=self.base/'demo';dataset.build(ROOT/'fixtures/manifest.json',out)
        rejects=json.loads((out/'rejected.json').read_text())
        self.assertEqual(sum('duplicate_item_id' in r['reasons'] for r in rejects),2)

    def test_wrong_arrow_schema_rejected(self):
        file=self.base/'wrong.parquet';pq.write_table(pa.table({'other':[1]}),file)
        with self.assertRaises(ValueError):dataset.validate_parquet(file)

    def test_same_schema_changed_value_rejected(self):
        out=self.base/'demo';dataset.build(ROOT/'fixtures/manifest.json',out)
        expected=dataset.validate_parquet(out/'records.parquet').to_pylist();expected[0]['stock_count']=999
        with self.assertRaises(ValueError):dataset.validate_parquet(out/'records.parquet',expected)

    def test_no_overwrite(self):
        out=self.base/'demo';dataset.build(ROOT/'fixtures/manifest.json',out)
        with self.assertRaises(FileExistsError):dataset.build(ROOT/'fixtures/manifest.json',out)

    def test_source_path_escape_withheld(self):
        manifest=json.loads((ROOT/'fixtures/manifest.json').read_text());manifest['pages']=manifest['pages'][:1];manifest['pages'][0]['html']='../outside.html'
        file=self.base/'manifest.json';file.write_text(json.dumps(manifest))
        report=dataset.build(file,self.base/'out');self.assertEqual(report['summary']['accepted'],0);self.assertEqual(report['summary']['withheld_pages'],1)

    def test_bad_observation_boolean_status_is_withheld(self):
        manifest=json.loads((ROOT/'fixtures/manifest.json').read_text());manifest['pages']=manifest['pages'][:1];manifest['pages'][0]['http_status']=True
        file=self.base/'manifest.json';file.write_text(json.dumps(manifest))
        self.assertEqual(dataset.build(file,self.base/'out')['summary']['withheld_pages'],1)

    def test_manifest_and_page_bounds(self):
        file=self.base/'manifest.json';file.write_text(json.dumps({'pages':[]}))
        with self.assertRaises(ValueError):dataset.build(file,self.base/'out')
        with self.assertRaises(ValueError):dataset.parse_records('<article class="record"></article>'*101)


if __name__=='__main__':unittest.main()
