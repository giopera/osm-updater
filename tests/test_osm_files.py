from osmupdater import filters as flt
from osmupdater.osm import DiffCollector, read_extract

FS = [flt.parse("nwr/amenity=charging_station")]

OSM = """<?xml version='1.0' encoding='UTF-8'?>
<osm version="0.6">
 <node id="1" version="1" timestamp="2026-01-01T00:00:00Z" lat="45.0" lon="9.0"><tag k="amenity" v="charging_station"/></node>
 <node id="2" version="1" lat="45.0" lon="9.1"/>
 <node id="3" version="1" lat="45.1" lon="9.1"/>
 <node id="4" version="1" lat="45.1" lon="9.0"/>
 <node id="5" version="1" lat="45.0" lon="9.2"><tag k="amenity" v="fuel"/></node>
 <way id="10" version="2"><nd ref="2"/><nd ref="3"/><nd ref="4"/><nd ref="2"/><tag k="amenity" v="charging_station"/></way>
 <relation id="20" version="1"><member type="node" ref="1" role=""/><member type="way" ref="10" role=""/>
   <tag k="amenity" v="charging_station"/></relation>
</osm>"""

OSC = """<?xml version='1.0' encoding='UTF-8'?>
<osmChange version="0.6">
 <modify><node id="1" version="2" lat="45.0" lon="9.0"/></modify>
 <create><node id="7" version="1" lat="45.5" lon="9.5"><tag k="amenity" v="charging_station"/></node></create>
 <create><node id="8" version="1" lat="48.8" lon="2.3"><tag k="amenity" v="charging_station"/></node></create>
 <modify><node id="3" version="2" lat="45.2" lon="9.1"/></modify>
 <modify><way id="11" version="1"><nd ref="7"/><nd ref="99"/><tag k="amenity" v="charging_station"/></way></modify>
 <delete><way id="10" version="3"/></delete>
</osmChange>"""


def test_read_extract(tmp_path):
    p = tmp_path / "x.osm"
    p.write_text(OSM)
    objs = {(o.osm_type, o.osm_id): o for o in read_extract(p, FS)}
    assert set(objs) == {("n", 1), ("w", 10), ("r", 20)}
    assert objs[("n", 1)].timestamp.year == 2026
    w = objs[("w", 10)]
    assert w.wkt().startswith("POLYGON((9.1 45.0,") and abs(w.lat - 45.0667) < 1e-3
    assert objs[("r", 20)].wkt().startswith("POINT(")


def test_diff_collector(tmp_path):
    p = tmp_path / "x.osc"
    p.write_text(OSC)
    c = DiffCollector(FS, known={("n", 1), ("w", 10)}, way_nodes={2, 3, 4}, bbox=(6.6, 35.2, 18.8, 47.1))
    c.apply_file(str(p))
    c.finish()
    assert [(o.osm_type, o.osm_id) for o in c.upserts] == [("n", 7)]  # Paris skipped
    assert sorted(c.deletes) == [("n", 1, 2), ("w", 10, 3)]  # n1 lost its tag, w10 deleted
    assert c.moved_nodes == {3}
    assert ("w", 11) in c.fetch
