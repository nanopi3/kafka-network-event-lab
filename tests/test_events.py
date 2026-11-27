import sys, unittest, sqlite3
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'src'))
from events import event, encode, decode
from consume import persist
class TestEvents(unittest.TestCase):
    def test_roundtrip(self): self.assertEqual(decode(encode(event(3)))['node'], 'node-4')
    def test_invalid(self):
        with self.assertRaises(ValueError): decode(b'{}')
    def test_duplicate_is_not_applied_twice(self):
        with sqlite3.connect(':memory:') as db:
            db.execute('CREATE TABLE events (id TEXT PRIMARY KEY,node TEXT,state TEXT,latency REAL)')
            value=event(1);self.assertTrue(persist(db,value));self.assertFalse(persist(db,value))
            self.assertEqual(db.execute('select count(*) from events').fetchone()[0],1)
