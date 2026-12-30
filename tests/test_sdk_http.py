"""Real installed SDK requests to an original loopback service."""
import json,tempfile,threading,unittest
from http.server import BaseHTTPRequestHandler,ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs,urlsplit
from nstdata_ai_crawl import NstDataClient
from collect import collect


class SDKTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.requests=[];cls.payload={};cls.fail_storage=False
        class Handler(BaseHTTPRequestHandler):
            def log_message(self,*args):pass
            def do_POST(self):
                body=json.loads(self.rfile.read(int(self.headers['Content-Length'])))
                cls.requests.append(('POST',self.path,body,self.headers.get('x-api-key')))
                raw=json.dumps({'err':False,'code':200,'data':cls.payload}).encode();self.send_response(200);self.send_header('Content-Length',str(len(raw)));self.end_headers();self.wfile.write(raw)
            def do_GET(self):
                cls.requests.append(('GET',self.path,None,self.headers.get('x-api-key')))
                if cls.fail_storage:self.send_response(503);self.end_headers();return
                raw=b'<article class="record">Original fictional HTML</article>';self.send_response(200);self.send_header('Content-Length',str(len(raw)));self.end_headers();self.wfile.write(raw)
        cls.server=ThreadingHTTPServer(('127.0.0.1',0),Handler);cls.thread=threading.Thread(target=cls.server.serve_forever,daemon=True);cls.thread.start()

    @classmethod
    def tearDownClass(cls):cls.server.shutdown();cls.server.server_close();cls.thread.join()

    def setUp(self):
        type(self).requests=[];type(self).fail_storage=False
        type(self).payload={'id':'fictional-task','status':'completed','success':True,'data':{'truncated':False,'metadata':{'statusCode':200},'html':'<h1>Original fixture</h1>'}}
        self.tmp=tempfile.TemporaryDirectory();self.addCleanup(self.tmp.cleanup);self.out=Path(self.tmp.name)/'capture'
        self.client=NstDataClient('fictional-contract-key',base_url='http://127.0.0.1:'+str(self.server.server_port));self.addCleanup(self.client.close)

    def run_capture(self):return collect('https://catalog.example.test/instruments',self.out,self.client)

    def test_real_post_settings_auth_and_manifest(self):
        self.assertEqual(self.run_capture()['status'],'accepted-observation')
        self.assertEqual(self.requests[0],('POST','/api/v1/crawl/scrape',{'url':'https://catalog.example.test/instruments','formats':['html'],'onlyMainContent':False,'timeout':60000},'fictional-contract-key'))
        manifest=json.loads((self.out/'manifest.json').read_text());self.assertFalse(manifest['pages'][0]['truncated']);self.assertEqual(manifest['pages'][0]['html'],'page.html')
        self.assertNotIn('fictional-contract-key',(self.out/'capture.json').read_text())

    def test_reference_read_inside_open_client(self):
        del self.payload['data']['html'];self.payload['data']['htmlRef']='original-ref'
        self.assertEqual(self.run_capture()['status'],'accepted-observation');self.assertEqual(len(self.requests),2)
        self.assertEqual(self.requests[1][1],'/api/v1/crawl/storage/read?st=original-ref')

    def test_unknown_truncation_does_not_read_body(self):
        del self.payload['data']['truncated']
        self.assertEqual(self.run_capture()['status'],'review');self.assertEqual(len(self.requests),1);self.assertFalse((self.out/'page.html').exists())

    def test_failed_target_not_accepted(self):
        self.payload['data']['metadata']['statusCode']=503
        self.assertEqual(self.run_capture()['status'],'review');self.assertFalse((self.out/'page.html').exists())

    def test_storage_failure_no_resubmit(self):
        del self.payload['data']['html'];self.payload['data']['htmlRef']='original-ref';type(self).fail_storage=True
        self.assertEqual(self.run_capture()['status'],'review');self.assertEqual([r[0] for r in self.requests],['POST','GET'])

    def test_existing_output_refused_before_submission(self):
        self.out.mkdir()
        with self.assertRaises(FileExistsError):self.run_capture()
        self.assertFalse(self.requests)

    def test_build_incompatible_source_url_rejected_before_submission(self):
        for url in ['https://catalog.example.test/instruments?private=example','https://catalog.example.test/instruments#section']:
            with self.subTest(url=url),self.assertRaises(ValueError):collect(url,self.out,self.client)
        self.assertFalse(self.requests);self.assertFalse(self.out.exists())


if __name__=='__main__':unittest.main()
