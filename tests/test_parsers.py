from property_etl.crawlers.parsers import extract, jsonld_listings, make_soup, split_selector

CARD_HTML = """
<li data-aut-id="itemBox">
  <a href="/item/rumah-minimalis-bintaro-iid-912345678">
    <img data-src="https://img.example.com/1.jpg">
    <span data-aut-id="itemPrice">Rp 1,5 Miliar</span>
    <span data-aut-id="itemTitle">  Rumah  Minimalis Bintaro </span>
    <span data-aut-id="item-location">Bintaro, Tangerang Selatan</span>
  </a>
</li>
"""

JSONLD_HTML = """
<script type="application/ld+json">
{"@type": "ItemList", "itemListElement": [
  {"@type": "ListItem", "item": {"@type": "House", "name": "Rumah A", "url": "/properti/a/hos1",
   "offers": {"price": 850000000, "priceCurrency": "IDR"},
   "address": {"addressLocality": "Depok", "addressRegion": "Jawa Barat"}}}
]}
</script>
"""


def test_split_selector():
    assert split_selector("a@href") == ("a", "href")
    assert split_selector("h2") == ("h2", None)
    assert split_selector("@data-id") == ("", "data-id")


def test_extract_text_attr_and_lazy_image():
    card = make_soup(CARD_HTML).select_one('li[data-aut-id="itemBox"]')
    base = "https://www.olx.co.id"
    assert extract(card, '[data-aut-id="itemTitle"]') == "Rumah Minimalis Bintaro"
    assert extract(card, '[data-aut-id="itemPrice"]') == "Rp 1,5 Miliar"
    assert extract(card, "a@href", base) == "https://www.olx.co.id/item/rumah-minimalis-bintaro-iid-912345678"
    assert extract(card, "img@src", base) == "https://img.example.com/1.jpg"
    assert extract(card, ".does-not-exist") is None


def test_jsonld_listings():
    items = jsonld_listings(make_soup(JSONLD_HTML), "https://www.rumah123.com")
    assert len(items) == 1
    assert items[0]["url"] == "https://www.rumah123.com/properti/a/hos1"
    assert items[0]["price"] == "850000000"
    assert items[0]["location"] == "Depok, Jawa Barat"
