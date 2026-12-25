"""Rules and names of the scraper. No website and no MinIO: python -m unittest"""
import io
import json
import unittest
from types import SimpleNamespace

import scrape_to_minio as s


def found(title, source="odc", **more):
    more.setdefault("about_cambodia", source != "odm")
    return s.Found(source, title, more.pop("url", f"https://example.test/{abs(hash(title))}.pdf"), more.pop("category", "agriculture"), **more)


class FakeMinio:
    def __init__(self):
        self.objects = {}

    def list_objects(self, bucket, prefix="", recursive=False):
        import hashlib
        return [SimpleNamespace(object_name=k, etag=hashlib.md5(v).hexdigest()) for k, v in self.objects.items() if k.startswith(prefix)]

    def get_object(self, bucket, key):
        body = io.BytesIO(self.objects[key])
        body.release_conn = lambda: None
        return body

    def put_object(self, bucket, key, data, length, **_):
        self.objects[key] = data.read()


class Rules(unittest.TestCase):
    def test_only_cambodian_farm_weather_and_water_documents(self):
        for title in ("Rice diseases in Cambodia", "សៀវភៅណែនាំដាំស្រូវ", "Small farms and floods", "ការស្រោចស្រពដំណាំបន្លែ"):
            self.assertIsNone(s.reason_to_skip(found(title)), title)
        expected = {
            "Procurement Plan for irrigation in Cambodia": "office or company paper",
            "Disclosable Version of the ISR - Cambodia Agricultural Project": "office or company paper",
            "អនុ\u200bក្រឹត្យ\u200bលេខ ៨៦ ស្ដីពីការកាត់ដីកសិកម្ម": "office or company paper",
            "កិច្ចព្រមព្រៀងកន្លែងនេសាទសហគមន៍តាវែង": "office or company paper",
            "Plasmodium falciparum and climate-smart rice villages in Cambodia": None,
            "Plasmodium falciparum in rice villages of Cambodia": "medical research",
            "Stock exchange of Cambodia": "other topic",
            "Rice policy in Viet Nam": "not about Cambodia",
            "Rice policy in Viet Nam and Cambodia": None,
        }
        for title, reason in expected.items():
            self.assertEqual(s.reason_to_skip(found(title)), reason, title)
        self.assertEqual(s.reason_to_skip(found("Mekong flood report", "odm")), "not about Cambodia")
        self.assertEqual(s.reason_to_skip(found("Rice in Cambodia", language="vi")), "language vi")

    def test_licences(self):
        for text, state in {"cc-by": "yes", "CC-BY-SA-4.0": "yes", "public-domain": "yes", "Creative Commons Attribution": "yes", "cc-by-nc-nd": "no",
                            "Creative Commons Attribution-NonCommercial": "no", "cc by-nc": "no", "License not specified": "not stated", "": "not stated", None: "not stated"}.items():
            self.assertEqual(s.licence_state(text), state, text)
        self.assertEqual(s.reason_to_skip(found("Rice in Cambodia", "openalex", licence="other-oa")), "licence not stated")
        self.assertIsNone(s.reason_to_skip(found("Rice in Cambodia", "odc", licence="License not specified")))


class Names(unittest.TestCase):
    def test_khmer_names_are_kept_and_different(self):
        a, b = found("សៀវភៅណែនាំដាំស្រូវប្រាំង"), found("ជំងឺម្រេចនៅកំពត")
        self.assertEqual(s.object_key(a, {}), "agriculture/RICE_DRY/odc_សៀវភៅណែនាំដាំស្រូវប្រាំង.pdf")
        self.assertEqual(s.object_key(b, {}), "agriculture/PEPPER/odc_ជំងឺម្រេចនៅកំពត.pdf")
        for title in ("ក" * 65 + "ក្រ" * 40, "ស្រូវ" * 90, "rice " * 90):
            name = s.object_key(found(title), {}).split("/")[-1]
            self.assertLessEqual(len(name.encode()), 255, "MinIO refuses longer names")
            self.assertFalse(s.clean_name(title).endswith("\u17d2"))

    def test_the_same_title_never_replaces_another_document(self):
        one, two = found("Rice report", url="https://a.test/1.pdf"), found("Rice report", url="https://a.test/2.pdf")
        key = s.object_key(one, {})
        self.assertEqual(s.object_key(one, {key: one.url}), key)
        self.assertNotEqual(s.object_key(two, {key: one.url}), key)
        self.assertNotEqual(s.object_key(two, {key: "unknown"}), key, "an older file without an entry stays")


class Copies(unittest.TestCase):
    def test_one_document_is_chosen_once(self):
        paper = dict(licence="cc-by")
        items = [found("Rice in Cambodia: a review", "openalex", url="https://a.test/1", **paper), found("Rice in Cambodia: a review", "openalex", url="https://a.test/1", category="flood", **paper),
                 found("Rice in Cambodia - A Review.", "europepmc", url="https://b.test/9", **paper), found("Rice report", url="https://c.test/1"), found("Rice report", url="https://c.test/2")]
        self.assertEqual([d for _, d in s.choose(items, s.Library())], ["new", "found twice", "same title already saved", "new", "new"])

    def test_the_library_is_remembered_and_deleted_files_stay_away(self):
        minio = FakeMinio()
        minio.objects["flood/openalex_Old_flood_study_of_Cambodia.pdf"] = b"old"
        library = s.Library(minio)
        library.files["agriculture/odc_A.pdf"] = {"url": "https://a.test/a"}
        library.files["agriculture/odc_B.pdf"] = {"url": "https://a.test/b"}
        library.refused["https://a.test/scan"] = "no text, probably a scan"
        minio.objects["agriculture/odc_A.pdf"] = b"a"  # B was deleted on the admin page
        library.save_catalogue()
        items = [found("Rice A", url="https://a.test/a"), found("Rice B", url="https://a.test/b"), found("Rice C", url="https://a.test/scan"),
                 found("Old flood study of Cambodia", "openalex", licence="cc-by"), found("Rice D")]
        self.assertEqual([d for _, d in s.choose(items, s.Library(minio))],
                         ["already saved", "deleted from the library", "no text, probably a scan", "same title already saved", "new"])

    def test_the_same_file_under_another_link_is_not_saved_again(self):
        minio = FakeMinio()
        library = s.Library(minio)
        original = s.download, s.check_text
        s.download, s.check_text = lambda web, url: b"%PDF-1.4 same", lambda data, khmer: None
        try:
            key = s.save(None, library, found("Rice one", licence="CC-BY-4.0", year="2020"))
            with self.assertRaisesRegex(s.Refused, "same file"):
                s.save(None, library, found("Rice two"))
        finally:
            s.download, s.check_text = original
        library.save_catalogue()
        entry = json.loads(minio.objects[s.CATALOGUE_KEY])["files"][key]
        self.assertEqual((entry["licence"], entry["year"], entry["source"]), ("CC-BY-4.0", "2020", "odc"))


class Files(unittest.TestCase):
    class Web:
        def __init__(self, body, length=None):
            self.body, self.headers = body, {"Content-Length": str(length)} if length else {}

        def get(self, url, **_):
            return self

        def __enter__(self):
            return self

        def __exit__(self, *_):
            return False

        def iter_content(self, size):
            yield from (self.body[i:i + size] for i in range(0, len(self.body), size))

    def test_the_limit_is_the_one_of_the_backend(self):
        self.assertEqual(s.MAX_PDF_BYTES, 25 * 1024 * 1024)
        for web in (self.Web(b"%PDF-", s.MAX_PDF_BYTES + 1), self.Web(b"%PDF-" + b"x" * s.MAX_PDF_BYTES)):
            with self.assertRaisesRegex(s.Refused, "25 MB"):
                s.download(web, "")
        with self.assertRaisesRegex(s.Refused, "not a PDF"):
            s.download(self.Web(b"<html>sign in</html>"), "")

    def test_a_website_that_says_wait_is_left_alone(self):
        web, asked = s.Web(), []
        web.session.get = lambda url, **_: asked.append(url) or SimpleNamespace(status_code=429, headers={"Retry-After": "3600"}, close=lambda: None)
        for _ in range(3):
            with self.assertRaises(s.Busy):
                web.get("https://slow.test/a.pdf")
        self.assertEqual(len(asked), 1)

    def test_a_file_without_text_is_refused(self):
        from pypdf import PdfWriter
        writer, out = PdfWriter(), io.BytesIO()
        writer.add_blank_page(200, 200)
        writer.write(out)
        with self.assertRaisesRegex(s.Refused, "scan"):
            s.check_text(out.getvalue(), False)
        with self.assertRaisesRegex(s.Refused, "cannot be opened"):
            s.check_text(b"%PDF-broken", False)


if __name__ == "__main__":
    unittest.main()
