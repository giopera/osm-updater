import pytest

from osmupdater import filters as flt


def test_parse_and_match():
    f = flt.parse("n/amenity=charging_station,fuel")
    assert f.types == {"n"} and f.key == "amenity" and f.values == {"charging_station", "fuel"}
    assert f.matches("n", {"amenity": "fuel"})
    assert not f.matches("w", {"amenity": "fuel"})
    assert not f.matches("n", {"amenity": "bank"})
    g = flt.parse("shop")
    assert g.types == {"n", "w", "r"} and g.values is None and g.matches("r", {"shop": "x"})
    assert flt.parse("w/highway=*").values is None
    assert flt.parse("amenity=fuel").canonical() == "nwr/amenity=fuel"


@pytest.mark.parametrize("bad", ["", "=x", "n/", "a/b=c", "x=", "k=v=w"])
def test_invalid(bad):
    with pytest.raises(ValueError):
        flt.parse(bad)


def test_covers_and_union():
    broad = flt.parse("nwr/amenity")
    narrow = flt.parse("n/amenity=fuel")
    assert broad.covers(narrow) and not narrow.covers(broad)
    assert flt.covered([narrow], [broad])
    assert not flt.covered([flt.parse("shop")], [broad])
    u = flt.union([[narrow], [broad], [flt.parse("amenity")]])
    assert u == [broad]
