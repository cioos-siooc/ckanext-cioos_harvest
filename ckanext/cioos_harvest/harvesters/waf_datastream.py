import hashlib
import json as json_stdlib
import logging
import re
import time
import unicodedata
from collections import OrderedDict
from pathlib import Path

import requests
from ckan.lib.helpers import json
from ckan.plugins.core import implements
from ckantoolkit import config
from lxml import etree
from sqlalchemy.orm import aliased

from ckan import model, plugins
from ckanext.cioos_harvest.harvesters.base import sanitize_tag, singleton_new
from ckanext.cioos_harvest.harvesters.shared_records import release_spatial_delete
from ckanext.cioos_harvest.harvesters.waf import WAFHarvesterISO19115_3
from ckanext.harvest.interfaces import IHarvester
from ckanext.harvest.model import HarvestObject
from ckanext.harvest.model import HarvestObjectExtra as HOExtra
from ckanext.harvest.queue import get_connection_redis
from ckanext.spatial.harvesters.waf import WAFHarvester

log = logging.getLogger(__name__)


class DatastreamSitemapHarvester(WAFHarvesterISO19115_3):
    """
    A Harvester for DataStream's ISO 19115-2 sitemap.

    Inherits CIOOS field handling (scheming/fluent/composite) from
    WAFHarvesterISO19115_3 but uses ckanext-spatial's standard ISODocument
    parser (not the ISO 19115-3 parser) and adds DataStream-specific
    processing: DOI normalization, Cohere auto-translation, and a
    single "Access DataStream" resource.
    """

    implements(IHarvester)

    __new__ = singleton_new

    redis_translation_store = "cohereTranslations"
    # translation/prompt-template.txt and glossary.json are cioos-commons'
    # translation/cohere/default/prompt-template.base.txt and glossary.json,
    # kept up to date by cioos-ckan-docker-base's sync-cioos-commons workflow.
    cioos_commons_url = "https://github.com/cioos-siooc/cioos-commons"
    # Overridable with ckan.cohere.model (CKAN__COHERE__MODEL).  Not
    # command-a-translate-08-2025: Cohere caps production keys at 1,000
    # calls/month on that model, less than one full DataStream harvest.
    default_cohere_model = "command-a-03-2025"

    # Lazy-loaded class-level caches for the prompt template, glossary, and
    # Cohere client.  Loading is deferred to the first translation call so a
    # missing API key or missing cohere package degrades gracefully (the
    # harvester continues; translations are skipped with a warning).
    _cohere_client = None
    _cohere_client_init_failed = False
    # After a 429 (rate limit or exhausted monthly quota) stop calling Cohere
    # until this time.monotonic() deadline instead of failing every string.
    _cohere_rate_limited_until = 0.0
    cohere_rate_limit_backoff = 3600
    # {"prompt", "glossary", "version"}, loaded on first use
    _translation_assets = None

    def info(self):
        return {
            "name": "datastream_sitemap",
            "title": "Sitemap Harvester for datastream ISO19115-2",
            "description": "site map listing datasets urls with avilable iso19115-2 xml",
        }

    # _validate_document and validate_config are inherited from
    # WAFHarvesterISO19115_3 — no need to override.

    # ------------------------------------------------------------------
    # Import stage — skip ISO 19115-3 monkey-patch
    # ------------------------------------------------------------------

    def import_stage(self, harvest_object):
        """Use standard ckanext-spatial ISODocument (not the ISO 19115-3 parser).

        WAFHarvesterISO19115_3.import_stage() monkey-patches spatial_base.ISODocument
        with the custom ISO 19115-3 parser.  DataStream XML is ISO 19115-2
        (gmi:MI_Metadata) and must be parsed by the standard ISODocument, so we
        bypass that monkey-patch by calling WAFHarvester.import_stage directly.
        """
        if release_spatial_delete(self, harvest_object):
            return True
        return WAFHarvester.import_stage(self, harvest_object)

    # ------------------------------------------------------------------
    # Translation
    # ------------------------------------------------------------------

    @classmethod
    def _get_cohere_client(cls):
        """Return a cached Cohere client, or None if it cannot be initialised.

        Returns None (with a one-time warning) if the ``cohere`` package is not
        installed or ``ckan.cohere.api_key`` is not configured.  Callers must
        handle None and fall back to leaving text untranslated.
        """
        if cls._cohere_client is not None:
            return cls._cohere_client
        if cls._cohere_client_init_failed:
            return None

        api_key = config.get("ckan.cohere.api_key")
        if not api_key:
            log.warning(
                "ckan.cohere.api_key is not set \u2014 DataStream harvest will "
                "proceed without translations."
            )
            cls._cohere_client_init_failed = True
            return None

        try:
            import cohere
        except ImportError:
            log.warning(
                "cohere package is not installed \u2014 DataStream harvest will "
                "proceed without translations."
            )
            cls._cohere_client_init_failed = True
            return None

        try:
            cls._cohere_client = cohere.ClientV2(api_key=api_key)
        except Exception as err:
            log.warning(
                "Could not initialise Cohere client (%s) \u2014 DataStream harvest "
                "will proceed without translations.",
                err,
            )
            cls._cohere_client_init_failed = True
            return None
        return cls._cohere_client

    @classmethod
    def _load_translation_assets(cls):
        if cls._translation_assets is None:
            folder = Path(__file__).parent.parent / "translation"
            prompt = (folder / "prompt-template.txt").read_bytes()
            glossary = (folder / "glossary.json").read_bytes()
            cls._translation_assets = {
                "prompt": prompt.decode("utf-8"),
                "glossary": json_stdlib.loads(glossary),
                # keys the Redis cache, so a synced prompt or glossary
                # change re-translates instead of serving old translations
                "version": hashlib.sha1(prompt + glossary).hexdigest()[:7],
            }
        return cls._translation_assets

    @classmethod
    def _build_glossary_entries(cls, source_lang, target_lang):
        # Same entry format as cioos-commons' config.json glossaryEntryFormat.
        return "\n".join(
            '- "%s" \u2192 "%s"' % (entry[source_lang], entry[target_lang])
            for entry in cls._load_translation_assets()["glossary"]
            if entry.get(source_lang) and entry.get(target_lang)
        )

    @classmethod
    def _cohere_model(cls):
        return config.get("ckan.cohere.model") or cls.default_cohere_model

    @classmethod
    def translation_method(cls, source_lang, target_lang):
        """Disclaimer, in ``target_lang``, for text machine-translated by
        translate_string: the source language, the Cohere model, and where the
        prompt and glossary come from.  Markdown, so the theme can link them."""
        model = cls._cohere_model()
        if target_lang == "fr":
            source = {"en": "de l'anglais"}.get(source_lang, "de " + source_lang)
            return (
                "Traduit %s par le modèle [Cohere](https://cohere.com) %s, avec "
                "les instructions et le glossaire de traduction de [cioos-commons](%s)"
                % (source, model, cls.cioos_commons_url)
            )
        source = {"fr": "French"}.get(source_lang, source_lang)
        return (
            "Translated from %s by the [Cohere](https://cohere.com) model %s, "
            "using the translation prompt and glossary from [cioos-commons](%s)"
            % (source, model, cls.cioos_commons_url)
        )

    def translate_string(
        self, redis_conn, string_to_translate, source_lang="en", target_lang="fr"
    ):
        assets = self._load_translation_assets()
        # Keyed on the model and prompt version so a cached translation is
        # always one translation_method() describes truthfully.
        store_name = "%s_%s_%s_%s_to_%s" % (
            self.redis_translation_store,
            self._cohere_model(),
            assets["version"],
            source_lang,
            target_lang,
        )
        # check for string in redis
        redis_trans = redis_conn.hget(store_name, string_to_translate)
        if redis_trans:
            # redis returns bytes unless decode_responses is set on the connection
            if isinstance(redis_trans, bytes):
                redis_trans = redis_trans.decode("utf-8")
            # replace non-breaking white space
            redis_trans = redis_trans.replace("\u00a0", " ")
            log.debug('"%s" found in cache', string_to_translate)
            return redis_trans

        client = self._get_cohere_client()
        if client is None:
            return None
        if time.monotonic() < DatastreamSitemapHarvester._cohere_rate_limited_until:
            return None

        lang_names = {"en": "English", "fr": "French"}
        try:
            prompt = (
                assets["prompt"]
                .replace("{{sourceLang}}", lang_names.get(source_lang, source_lang))
                .replace("{{targetLang}}", lang_names.get(target_lang, target_lang))
                .replace(
                    "{{glossaryEntries}}",
                    "(%s \u2192 %s)\n%s"
                    % (
                        source_lang,
                        target_lang,
                        self._build_glossary_entries(source_lang, target_lang),
                    ),
                )
                # keep the text inside the prompt's data delimiters
                .replace(
                    "{{originalText}}",
                    re.sub(
                        r"</?text_to_translate>", "", string_to_translate, flags=re.I
                    ),
                )
            )

            response = client.chat(
                model=self._cohere_model(),
                messages=[{"role": "user", "content": prompt}],
            )
            translated = response.message.content[0].text.strip()
            # replace non-breaking white space
            translated = translated.replace("\u00a0", " ")

            # save translation to redis
            if translated:
                log.debug('"%s" saved to cache', string_to_translate)
                redis_conn.hset(store_name, mapping={string_to_translate: translated})
                return translated
        except Exception as err:
            if getattr(err, "status_code", None) == 429:
                DatastreamSitemapHarvester._cohere_rate_limited_until = (
                    time.monotonic() + self.cohere_rate_limit_backoff
                )
                log.warning(
                    "Cohere rate limit reached (%s) \u2014 skipping translations "
                    "for the next %d s.",
                    getattr(err, "body", err),
                    self.cohere_rate_limit_backoff,
                )
                return None
            log.warning(
                'Could not translate text "%s" via Cohere: %s',
                string_to_translate[:80],
                err,
            )

        return None

    # ------------------------------------------------------------------
    # License helpers
    # ------------------------------------------------------------------

    @staticmethod
    def _extract_use_limitation_url(harvest_object):
        """Parse the first gmd:useLimitation URL from harvest_object.content.

        DataStream XML stores the license as
        ``gmd:useLimitation/gco:CharacterString`` (free-text), not as
        ``gmd:useConstraints/gmd:MD_RestrictionCode`` (controlled vocabulary).
        ckanext-spatial's ISODocument only reads the latter, so ``extras['licence']``
        ends up as an empty list and ``license_id`` is never set.

        Returns the URL string, or ``None`` if it cannot be extracted.
        """
        try:
            content = getattr(harvest_object, "content", None)
            if not isinstance(content, (str, bytes)):
                return None
            if isinstance(content, str):
                content = content.encode("utf-8")
            tree = etree.fromstring(content)
            ns = {
                "gmd": "http://www.isotc211.org/2005/gmd",
                "gco": "http://www.isotc211.org/2005/gco",
            }
            urls = tree.xpath(
                ".//gmd:MD_LegalConstraints/gmd:useLimitation"
                "/gco:CharacterString/text()",
                namespaces=ns,
            )
            return next((url.strip() for url in urls if url.strip()), None)
        except Exception as exc:
            log.debug("DataStream: could not parse useLimitation: %s", exc)
            return None

    @staticmethod
    def _lookup_license_by_url(url):
        """Reverse-lookup license fields (id, title, url) by URL.

        Checks the CKAN license register first (populated when
        ``licenses_group_url`` is configured to the CIOOS license file), then
        falls back to loading the local ``ckan_license.json`` shipped with
        ``cioos-siooc-schema``.  Trailing slashes are normalised before
        comparison.

        Returns a dict ``{'id': ..., 'title': ..., 'url': ...}`` or ``None``.
        """
        url_stripped = url.rstrip("/")

        # 1. Try CKAN license register
        try:
            register = model.Package.get_license_register()
            for lid, lic in register.items():
                if getattr(lic, "url", "").rstrip("/") == url_stripped:
                    return {
                        "id": lid,
                        "title": getattr(lic, "title", ""),
                        "url": getattr(lic, "url", url),
                    }
        except Exception:
            pass

        # 2. Fall back to the CIOOS ckan_license.json
        try:
            # waf_datastream.py: harvesters/ → cioos_harvest/ → ckanext/
            #   → ckanext-cioos_harvest/ → src_extensions/ (or src/)
            lic_path = (
                Path(__file__).parent.parent.parent.parent.parent
                / "cioos-siooc-schema"
                / "ckan_license.json"
            )
            if lic_path.exists():
                for lic_data in json_stdlib.loads(lic_path.read_text(encoding="utf-8")):
                    if lic_data.get("url", "").rstrip("/") == url_stripped:
                        return {
                            "id": lic_data["id"],
                            "title": lic_data.get("title", ""),
                            "url": lic_data.get("url", url),
                        }
        except Exception as exc:
            log.debug("DataStream: CIOOS license file lookup failed: %s", exc)

        return None

    # ------------------------------------------------------------------
    # Responsible party helpers
    # ------------------------------------------------------------------

    @staticmethod
    def _parse_cited_responsible_party(harvest_object):
        """Parse gmd:citedResponsibleParty elements from DataStream XML.

        Extracts individual/organisation names and roles from
        ``gmd:CI_Citation/gmd:citedResponsibleParty/gmd:CI_ResponsibleParty``.
        Parties with identical ``(individual-name, organisation-name)`` keys are
        merged into a single dict; if merged, ``role`` becomes a list, otherwise
        it stays a plain string.

        Returns a list of dicts with keys:
            ``individual-name``, ``organisation-name``, ``role``
        """
        try:
            content = getattr(harvest_object, "content", None)
            if not isinstance(content, (str, bytes)):
                return []
            if isinstance(content, str):
                content = content.encode("utf-8")
            tree = etree.fromstring(content)
            ns = {
                "gmd": "http://www.isotc211.org/2005/gmd",
                "gco": "http://www.isotc211.org/2005/gco",
            }
            parties = tree.xpath(
                ".//gmd:CI_Citation/gmd:citedResponsibleParty/gmd:CI_ResponsibleParty",
                namespaces=ns,
            )

            merged = OrderedDict()
            for party in parties:
                ind_names = party.xpath(
                    "gmd:individualName/gco:CharacterString/text()", namespaces=ns
                )
                org_names = party.xpath(
                    "gmd:organisationName/gco:CharacterString/text()", namespaces=ns
                )
                roles = party.xpath(
                    "gmd:role/gmd:CI_RoleCode/@codeListValue", namespaces=ns
                )

                ind_name = ind_names[0].strip() if ind_names else ""
                org_name = org_names[0].strip() if org_names else ""
                role = roles[0].strip() if roles else ""

                key = (ind_name, org_name)
                if key in merged:
                    existing = merged[key]["role"]
                    if isinstance(existing, list):
                        existing.append(role)
                    else:
                        merged[key]["role"] = [existing, role]
                else:
                    merged[key] = {
                        "individual-name": ind_name,
                        "organisation-name": org_name,
                        "role": role,
                    }

            return list(merged.values())
        except Exception as exc:
            log.debug("DataStream: could not parse citedResponsibleParty: %s", exc)
            return []

    @staticmethod
    def _map_responsible_org_to_contact(responsible_organisation):
        """Convert ckanext-spatial responsible-organisation to CIOOS flat format.

        ckanext-spatial nested format::

            {'individual-name': ..., 'organisation-name': ...,
             'contact-info': {'email': ..., 'online-resource': ...}, 'role': ...}

        CIOOS schema expected flat format::

            {'individual-name': ..., 'organisation-name': ...,
             'contact-info_email': ..., 'contact-info_online-resource': ...,
             'role': ...}
        """
        result = []
        for org in responsible_organisation or []:
            contact_info = org.get("contact-info") or {}
            result.append(
                {
                    "individual-name": org.get("individual-name", ""),
                    "organisation-name": org.get("organisation-name", ""),
                    "contact-info_email": contact_info.get("email", ""),
                    "contact-info_online-resource": contact_info.get(
                        "online-resource", ""
                    ),
                    "role": org.get("role", ""),
                }
            )
        return result

    # ------------------------------------------------------------------
    # DOI normalisation
    # ------------------------------------------------------------------

    @staticmethod
    def _normalise_doi_url(identifier):
        """Return *identifier* as a fully-qualified HTTPS URL.

        DataStream XML sometimes stores the identifier as a bare DOI path
        (e.g. ``10.25976/rbmo-8i70``) rather than a full URL.  Everything
        downstream (resource URL, citation, unique-resource-identifier-full)
        needs a proper URL, so we normalise here.

        Rules (applied in order):
        1. Already a URL (starts with ``http://`` or ``https://``) — return
           as-is (but upgrade http → https for consistency).
        2. Starts with ``doi:`` — strip the prefix and prepend
           ``https://doi.org/``.
        3. Anything else — assume it is a bare DOI path and prepend
           ``https://doi.org/``.
        """
        if not identifier:
            return identifier
        identifier = identifier.strip()
        if identifier.lower().startswith("https://"):
            return identifier
        if identifier.lower().startswith("http://"):
            return "https://" + identifier[7:]
        if identifier.lower().startswith("doi:"):
            return "https://doi.org/" + identifier[4:]
        # bare DOI path or anything else
        log.debug("DataStream: normalising bare identifier to DOI URL: %s", identifier)
        return "https://doi.org/" + identifier

    # ------------------------------------------------------------------
    # Package dict construction
    # ------------------------------------------------------------------

    def get_package_dict(self, iso_values, harvest_object):
        log.debug(" *** in waf_Datastream get_package_dict")

        # ----------------------------------------------------------------
        # Step 1 — Normalize language code (3-letter → 2-letter)
        # ----------------------------------------------------------------
        # ckanext-spatial returns 'eng' from gmd:LanguageCode; the CIOOS
        # select field only accepts 'en' or 'fr'.
        if iso_values.get("metadata-language"):
            iso_values["metadata-language"] = iso_values["metadata-language"][:2]

        primary_lang = (iso_values.get("metadata-language") or "en")[:2]

        # ----------------------------------------------------------------
        # Step 2 — Normalise the DOI identifier to a full HTTPS URL
        # ----------------------------------------------------------------
        if iso_values.get("unique-resource-identifier"):
            iso_values["unique-resource-identifier"] = self._normalise_doi_url(
                iso_values["unique-resource-identifier"]
            )
        doi_url = iso_values.get("unique-resource-identifier", "")

        redis_conn = get_connection_redis()

        # ----------------------------------------------------------------
        # Step 3 — Translate keywords and build iso_values['tags']
        # ----------------------------------------------------------------
        # The fluent_tags handler in WAFHarvesterISO19115_3 reads from
        # iso_values['tags'] to produce package_dict['keywords'] as a flat
        # dict {"en": [...], "fr": [...]}.  We build translated tag strings
        # here so that handler receives bilingual entries.
        #
        # Save the original keyword items before clearing 'tags' — we need
        # them after super() resets things.
        original_keywords = iso_values.get("keywords", [])

        translated_tags = []
        has_translation = False
        for item in original_keywords:
            keyword_raw = item.get("keyword", [])
            if not isinstance(keyword_raw, list):
                keyword_raw = [keyword_raw]

            for kw_raw in keyword_raw:
                if isinstance(kw_raw, bytes):
                    kw_raw = kw_raw.decode("utf-8")
                try:
                    kw_obj = json.loads(kw_raw)
                    if not isinstance(kw_obj, dict):
                        kw_obj = str(kw_obj)
                except (ValueError, TypeError):
                    kw_obj = kw_raw

                if isinstance(kw_obj, dict):
                    en_str = kw_obj.get("en", "") or ""
                    fr_str = kw_obj.get("fr", "") or ""
                    if isinstance(en_str, list):
                        en_str = en_str[0] if en_str else ""
                    if isinstance(fr_str, list):
                        fr_str = fr_str[0] if fr_str else ""
                else:
                    # Assign the raw keyword to the correct language slot
                    if primary_lang == "fr":
                        en_str = ""
                        fr_str = str(kw_obj) if kw_obj else ""
                    else:
                        en_str = str(kw_obj) if kw_obj else ""
                        fr_str = ""

                if en_str and not fr_str:
                    en_str = unicodedata.normalize("NFKD", en_str.replace('"', ""))
                    translated = self.translate_string(redis_conn, en_str, "en", "fr")
                    fr_str = translated or en_str
                    if translated:
                        has_translation = True
                elif fr_str and not en_str:
                    fr_str = unicodedata.normalize("NFKD", fr_str.replace('"', ""))
                    translated = self.translate_string(redis_conn, fr_str, "fr", "en")
                    en_str = translated or fr_str
                    if translated:
                        has_translation = True

                if en_str or fr_str:
                    translated_tags.append(json.dumps({"en": en_str, "fr": fr_str}))

        if not translated_tags:
            translated_tags = [json.dumps({"en": "other", "fr": "autre"})]

        # Always include a "datastream" keyword in both languages so the
        # required fluent_tags field is never empty and records are easily
        # identifiable as DataStream-sourced.
        translated_tags.append(json.dumps({"en": "datastream", "fr": "datastream"}))

        # Replace iso_values['tags'] with our translated bilingual entries.
        # The spatial base's tag processing expects dicts with a 'name' key;
        # it would fail on our JSON strings.  WAFHarvesterISO19115_3 calls
        # super().get_package_dict() first (which processes tags as dicts),
        # then runs the fluent handler which reads iso_values['tags'] directly.
        # We store the bilingual tags in a separate key and inject them into
        # iso_values['tags'] AFTER super() to avoid breaking the spatial base.
        iso_values["_datastream_tags"] = translated_tags
        iso_values["tags"] = []  # suppress spatial base tag processing

        if has_translation:
            other_lang = "fr" if primary_lang == "en" else "en"
            iso_values["keywords_translation_method"] = {
                primary_lang: "",
                other_lang: self.translation_method(primary_lang, other_lang),
            }

        # ----------------------------------------------------------------
        # Step 4 — Translate title
        # ----------------------------------------------------------------
        title_raw = iso_values.get("title", "")
        if isinstance(title_raw, str) and not title_raw.strip().startswith("{"):
            other_lang = "fr" if primary_lang == "en" else "en"
            translated = self.translate_string(
                redis_conn, title_raw, primary_lang, other_lang
            )
            title_dict = {primary_lang: title_raw, other_lang: translated or title_raw}
            # Store as JSON dict — WAFHarvesterISO19115_3 decodes it for
            # both the plain title and the title_translated fluent field.
            iso_values["title"] = json.dumps(title_dict)
            # only claim machine translation when it actually happened
            if translated:
                iso_values["title_translation_method"] = {
                    primary_lang: "",
                    other_lang: self.translation_method(primary_lang, other_lang),
                }

        # ----------------------------------------------------------------
        # Step 5 — Translate abstract/notes
        # ----------------------------------------------------------------
        abstract_raw = iso_values.get("abstract", "")
        if isinstance(abstract_raw, str) and not abstract_raw.strip().startswith("{"):
            other_lang = "fr" if primary_lang == "en" else "en"
            translated = self.translate_string(
                redis_conn, abstract_raw, primary_lang, other_lang
            )
            abstract_dict = {
                primary_lang: abstract_raw,
                other_lang: translated or abstract_raw,
            }
            iso_values["abstract"] = json.dumps(abstract_dict)
            # only claim machine translation when it actually happened
            if translated:
                iso_values["abstract_translation_method"] = {
                    primary_lang: "",
                    other_lang: self.translation_method(primary_lang, other_lang),
                }

        # ----------------------------------------------------------------
        # Step 5.5 — Pre-set metadata-reference-date from gmd:dateStamp
        # ----------------------------------------------------------------
        # waf.py's get_package_dict() derives metadata_created / metadata_modified
        # from iso_values['metadata-reference-date'].  For ISO 19115-2 (DataStream),
        # ckanext-spatial's ISODocument does not populate this key — it only reads
        # gmd:CI_Date elements under the resource citation, not gmd:dateStamp.
        # Pre-populating it here (from gmd:dateStamp via iso_values['metadata-date'])
        # ensures waf.py's derivation runs with correct values during super().
        if not iso_values.get("metadata-reference-date"):
            _ds = iso_values.get("metadata-date", "")
            if _ds:
                _date_only = str(_ds)[:10]
                iso_values["metadata-reference-date"] = [
                    {"type": "Creation", "value": _date_only},
                    {"type": "Revision", "value": _date_only},
                ]

        # ----------------------------------------------------------------
        # Step 6 — CIOOS field handling via WAFHarvesterISO19115_3
        # ----------------------------------------------------------------
        # This runs: _expand_point_bboxes, spatial base get_package_dict,
        # scheming/fluent/composite field handlers, license resolution,
        # ecv, metadata_created/modified, title/notes plain-string override.
        package_dict = super().get_package_dict(
            iso_values, harvest_object
        )

        # ----------------------------------------------------------------
        # Step 6.3 — Extras cleanup
        # ----------------------------------------------------------------
        # ckanext-spatial serializes gmd:EX_VerticalExtent elements as raw XML
        # strings when all sub-elements carry gco:nilReason="missing".
        # Those blobs carry no useful data and are not expected by the CIOOS portal.
        if "vertical-extent" in package_dict:
            vertical_extent = package_dict["vertical-extent"]
            # ckanext-spatial returns a list of raw XML str/bytes when all
            # sub-elements carry nilReason; real extent would be a list of dicts.
            if isinstance(vertical_extent, list) and (
                not vertical_extent or not isinstance(vertical_extent[0], dict)
            ):
                del package_dict["vertical-extent"]

        # ckanext-spatial serializes an empty access-constraints list as the
        # JSON string '[]'.  The CIOOS portal stores it as an empty string.
        for extra_item in package_dict.get("extras", []):
            if (
                extra_item["key"] == "access_constraints"
                and extra_item["value"] == "[]"
            ):
                extra_item["value"] = ""

        # Store the source XML so downstream tools (portal, plugin.py) can
        # access it.  plugin.py also sets this, but setting it here ensures it
        # is available even when plugin.py is not in the call stack (e.g. tests).
        if not package_dict.get("harvest_document_content"):
            _content = getattr(harvest_object, "content", None)
            if _content:
                package_dict["harvest_document_content"] = (
                    _content
                    if isinstance(_content, str)
                    else _content.decode("utf-8", errors="replace")
                ).strip()  # remove leading \n left by the XML-declaration regex in fetch_stage

        # ----------------------------------------------------------------
        # Step 6.4 — Truncate dataset-reference-date values to date-only
        # ----------------------------------------------------------------
        # ckanext-spatial's ISODocument returns full ISO datetime strings
        # (e.g. '2023-01-19T20:54:15.592Z'); the CIOOS portal expects
        # date-only strings (e.g. '2023-01-19').
        for _entry in package_dict.get("dataset-reference-date", []):
            if isinstance(_entry, dict) and _entry.get("value"):
                _entry["value"] = str(_entry["value"])[:10]

        # ----------------------------------------------------------------
        # Step 6.5 — License: useLimitation → licence extra / use-constraints / license_id
        # ----------------------------------------------------------------
        # DataStream XML stores the license as gmd:useLimitation/gco:CharacterString
        # (a free-text URL), not as gmd:useConstraints/gmd:MD_RestrictionCode.
        # ckanext-spatial's ISODocument only reads useConstraints, so extras['licence']
        # ends up as '[]' and license_id is never resolved by the base class.
        # We parse the raw XML directly, fix the extras, and do a URL-based
        # license ID lookup against the CIOOS ckan_license.json.
        _license_url = self._extract_use_limitation_url(harvest_object)
        if _license_url:
            # Fix extras.licence (set by ckanext-spatial as empty list → '[]')
            for extra_item in package_dict.get("extras", []):
                if extra_item["key"] == "licence":
                    extra_item["value"] = _license_url
                    break
            else:
                package_dict.setdefault("extras", []).append(
                    {"key": "licence", "value": _license_url}
                )

            # Add extras.use-constraints (mirrors plugin.py ISpatialHarvester logic)
            if not any(
                extra_item["key"] == "use-constraints"
                for extra_item in package_dict.get("extras", [])
            ):
                package_dict["extras"].append(
                    {"key": "use-constraints", "value": _license_url}
                )

            # Resolve license id/title/url by URL when the base class could not
            _lic = self._lookup_license_by_url(_license_url)
            if _lic:
                if not package_dict.get("license_id"):
                    package_dict["license_id"] = _lic["id"]
                if not package_dict.get("license_title"):
                    package_dict["license_title"] = _lic.get("title", "")
                if not package_dict.get("license_url"):
                    package_dict["license_url"] = _lic.get("url", _license_url)
            elif not package_dict.get("license_id"):
                package_dict["license_id"] = _license_url
                log.warning(
                    "license_id not resolved for URL %r — using URL as fallback",
                    _license_url,
                )

        # ----------------------------------------------------------------
        # Step 6.6 — cited-responsible-party and metadata-point-of-contact
        # ----------------------------------------------------------------
        # ckanext-spatial's ISODocument does not populate these for
        # gmi:MI_Metadata documents.  We parse cited-responsible-party
        # directly from the raw XML (gmd:CI_Citation) and build
        # metadata-point-of-contact by flattening iso_values['responsible-organisation']
        # from the nested ckanext-spatial format into the CIOOS flat format.
        if not package_dict.get("cited-responsible-party"):
            _crp = self._parse_cited_responsible_party(harvest_object)
            if _crp:
                package_dict["cited-responsible-party"] = _crp

        if not package_dict.get("metadata-point-of-contact"):
            _resp_org = iso_values.get("responsible-organisation", [])
            _mpoc = self._map_responsible_org_to_contact(_resp_org)
            if _mpoc:
                package_dict["metadata-point-of-contact"] = _mpoc

        # Propagate to iso_values so the Cioos_HarvestPlugin ISpatialHarvester
        # callback can read them for responsible-organisation → group mapping.
        if package_dict.get("cited-responsible-party"):
            iso_values["cited-responsible-party"] = package_dict[
                "cited-responsible-party"
            ]
        if package_dict.get("metadata-point-of-contact"):
            iso_values["metadata-point-of-contact"] = package_dict[
                "metadata-point-of-contact"
            ]

        # ----------------------------------------------------------------
        # Step 6.7 — metadata-reference-date from gmd:dateStamp (fallback)
        # ----------------------------------------------------------------
        # Step 5.5 pre-sets iso_values['metadata-reference-date'] so that
        # waf.py's metadata_created/metadata_modified derivation works during
        # super().  The schema handler inside super() should move it into
        # package_dict; this guard handles any edge case where it did not.
        if not package_dict.get("metadata-reference-date"):
            _metadata_date = iso_values.get("metadata-date", "")
            if _metadata_date:
                _date_only = str(_metadata_date)[:10]
                package_dict["metadata-reference-date"] = [
                    {"type": "Creation", "value": _date_only},
                    {"type": "Revision", "value": _date_only},
                ]

        # ----------------------------------------------------------------
        # Step 6.8 — included_in_data_catalogue
        # ----------------------------------------------------------------
        # Mark all DataStream harvested records as belonging to the DataStream
        # catalogue.  This allows the CIOOS portal to display a "View on
        # DataStream" badge and filter by catalogue membership.
        if not package_dict.get("included_in_data_catalogue"):
            package_dict["included_in_data_catalogue"] = [
                {
                    "description": "DataStream is an open access platform for water quality data",
                    "name": "DataStream",
                    "url": "https://datastream.org",
                }
            ]

        # ----------------------------------------------------------------
        # Step 7 — Inject translated keywords
        # ----------------------------------------------------------------
        # Now that super() has run, inject our pre-translated tags into
        # iso_values['tags'] and re-run the fluent_tags handler manually
        # to produce the correct {"en": [...], "fr": [...]} format.
        iso_values["tags"] = iso_values.pop("_datastream_tags", [])

        # Also update iso_values["keywords"] so that plugin.py's
        # ISpatialHarvester callback (which reads from iso_values["keywords"]
        # via tag_source=field["field_name"]) produces bilingual output
        # instead of overwriting with the original monolingual raw keywords.
        iso_values["keywords"] = [
            {"keyword": tag_str} for tag_str in iso_values["tags"]
        ]

        loaded_plugins = plugins.toolkit.config.get("ckan.plugins", "")
        if "scheming_datasets" in loaded_plugins and "fluent" in loaded_plugins:
            schema = plugins.toolkit.h.scheming_get_dataset_schema("dataset")
            schema_languages = plugins.toolkit.h.fluent_form_languages(schema=schema)
            kw_field_value = {lang: [] for lang in schema_languages}
            for tag_str in iso_values["tags"]:
                tag_obj = self.from_json(tag_str)
                if isinstance(tag_obj, dict):
                    for lang, tag_value in tag_obj.items():
                        if lang in schema_languages:
                            kw_field_value[lang].append(sanitize_tag(tag_value))
                else:
                    kw_field_value[primary_lang].append(sanitize_tag(str(tag_obj)))
            package_dict["keywords"] = kw_field_value
        package_dict["tags"] = []

        # ----------------------------------------------------------------
        # Step 8 — Fix name / id from DOI path
        # ----------------------------------------------------------------
        # WAFHarvesterISO19115_3 derives name from guid.replace('.', '-')
        # which leaves '/' un-replaced.  DataStream GUIDs are bare DOI
        # paths (e.g. '10.25976/30dz-8f05') so we replace both '.' and '/'.
        guid = iso_values.get("guid", "")
        if guid:
            name = guid.replace(".", "-").replace("/", "-")
            package_dict["name"] = name
            package_dict["id"] = name

        # ----------------------------------------------------------------
        # Step 9 — Citation as a bilingual dict
        # ----------------------------------------------------------------
        package_dict["citation"] = {"en": doi_url, "fr": doi_url}

        # ----------------------------------------------------------------
        # Step 10 — unique-resource-identifier-full
        # ----------------------------------------------------------------
        package_dict["unique-resource-identifier-full"] = [{"code": doi_url}]

        # ----------------------------------------------------------------
        # Step 11 — Single "Access DataStream" resource
        # ----------------------------------------------------------------
        package_dict["resources"] = [
            {
                "url": doi_url,
                "name": "Access DataStream",
                "name_translated": {"en": "Access DataStream"},
                "description": "",
                "description_translated": {},
                "format": "HTML",
                "resource_locator_protocol": "",
                "resource_locator_function": "",
            }
        ]

        # ----------------------------------------------------------------
        # Step 12 — projects (mirrors plugin.py logic for standalone use)
        # ----------------------------------------------------------------
        if "projects" not in package_dict:
            package_dict["projects"] = iso_values.get("keyword-project", [])

        # ----------------------------------------------------------------
        # Step 13 — temporal-extent as a top-level list with date-only values
        # ----------------------------------------------------------------
        # ckanext-spatial's SpatialHarvester stores temporal extent as two
        # separate extras ('temporal-extent-begin', 'temporal-extent-end')
        # with full ISO datetime strings.  The CIOOS portal expects a
        # top-level list of {'begin': 'YYYY-MM-DD', 'end': 'YYYY-MM-DD'}.
        # Build this from iso_values (preferred) or fall back to extras.
        if not package_dict.get("temporal-extent"):
            te_raw = iso_values.get("temporal-extent", [])
            if te_raw:
                entries = []
                for extent in te_raw:
                    extent_entry = {}
                    if extent.get("begin"):
                        extent_entry["begin"] = extent["begin"][:10]
                    if extent.get("end"):
                        extent_entry["end"] = extent["end"][:10]
                    if extent_entry:
                        entries.append(extent_entry)
                if entries:
                    package_dict["temporal-extent"] = entries
            else:
                # Fall back to the extras that ckanext-spatial added
                begin = end = ""
                kept_extras = []
                for extra_item in package_dict.get("extras", []):
                    if extra_item["key"] == "temporal-extent-begin":
                        begin = (extra_item["value"] or "")[:10]
                    elif extra_item["key"] == "temporal-extent-end":
                        end = (extra_item["value"] or "")[:10]
                    else:
                        kept_extras.append(extra_item)
                if begin or end:
                    package_dict["temporal-extent"] = [{"begin": begin, "end": end}]
                    package_dict["extras"] = kept_extras

        # ----------------------------------------------------------------
        # Step 14 — EOV default
        # ----------------------------------------------------------------
        if not package_dict.get("eov"):
            package_dict["eov"] = ["other"]

        return package_dict

    # ------------------------------------------------------------------
    # Gather stage
    # ------------------------------------------------------------------

    def gather_stage(self, harvest_job, collection_package_id=None):
        log = logging.getLogger(__name__ + ".WAF.gather")
        log.debug("WafHarvester gather_stage for job: %r", harvest_job)

        self.harvest_job = harvest_job

        # Get source URL
        source_url = harvest_job.source.url

        self._set_source_config(harvest_job.source.config)

        ######  Get current harvest object out of db ######

        url_to_modified_db = {}  ## mapping of url to last_modified in db
        url_to_ids = {}  ## mapping of url to guid in db

        HOExtraAlias1 = aliased(HOExtra)
        HOExtraAlias2 = aliased(HOExtra)
        query = (
            model.Session.query(
                HarvestObject.guid,
                HarvestObject.package_id,
                HOExtraAlias1.value,
                HOExtraAlias2.value,
            )
            .join(HOExtraAlias1, HarvestObject.extras)
            .join(HOExtraAlias2, HarvestObject.extras)
            .filter(HOExtraAlias1.key == "waf_modified_date")
            .filter(HOExtraAlias2.key == "waf_location")
            .filter(HarvestObject.current.is_(True))
            .filter(HarvestObject.harvest_source_id == harvest_job.source.id)
        )

        for guid, package_id, modified_date, url in query:
            url_to_modified_db[url] = modified_date
            url_to_ids[url] = (guid, package_id)

        ######  Get current list of records from source ######

        # Get contents of sitemap.xml
        # https://datastream.org/dataset/sitemap.xml
        try:
            sitemap_response = requests.get(source_url, timeout=60)
            sitemap_response.raise_for_status()
        except requests.exceptions.RequestException as err:
            self._save_gather_error(
                "Unable to get content for URL: %s: %r" % (source_url, err), harvest_job
            )
            return None

        sitemape_content = sitemap_response.text

        # using dataset urls, generate url to xml metadata files. aka add /iso19115.xml to end
        url_to_modified_harvest = {}  ## mapping of url to last_modified in harvest
        try:
            # convert xml content to lxml etree
            sitemap_tree = etree.fromstring(str.encode(sitemape_content))
            for url_node in sitemap_tree.findall(
                ".//{http://www.sitemaps.org/schemas/sitemap/0.9}url"
            ):
                loc_node = url_node.find(
                    ".//{http://www.sitemaps.org/schemas/sitemap/0.9}loc"
                )
                last_modified_node = url_node.find(
                    ".//{http://www.sitemaps.org/schemas/sitemap/0.9}lastmod"
                )
                # DataStream serves metadata under a language path
                # (https://datastream.org/en-ca/dataset/{uuid}/iso19115.xml);
                # matches the URLs already stored by production harvests.
                base_url = loc_node.text
                if (
                    "/dataset/" in base_url
                    and "/en-ca/" not in base_url
                    and "/fr-ca/" not in base_url
                ):
                    base_url = base_url.replace("/dataset/", "/en-ca/dataset/", 1)
                url = base_url + "/iso19115.xml"
                modified_date = last_modified_node.text
                url_to_modified_harvest[url] = modified_date
        except Exception as err:
            msg = "Error extracting URLs from %s, error was %r" % (source_url, err)
            self._save_gather_error(msg, harvest_job)
            return None

        ######  Compare source and db ######

        harvest_locations = set(url_to_modified_harvest.keys())
        old_locations = set(url_to_modified_db.keys())

        new = harvest_locations - old_locations
        delete = old_locations - harvest_locations
        possible_changes = old_locations & harvest_locations
        change = []

        for item in possible_changes:
            if (
                not url_to_modified_harvest[item]
                or not url_to_modified_db[item]  # if there is no date assume change
                or url_to_modified_harvest[item] > url_to_modified_db[item]
            ):
                change.append(item)

        def create_extras(url, date, status):
            extras = [
                HOExtra(key="waf_modified_date", value=date),
                HOExtra(key="waf_location", value=url),
                HOExtra(key="status", value=status),
            ]
            if collection_package_id:
                extras.append(
                    HOExtra(key="collection_package_id", value=collection_package_id)
                )
            return extras

        ids = []
        for location in new:
            guid = hashlib.md5(location.encode("utf8", "ignore")).hexdigest()
            obj = HarvestObject(
                job=harvest_job,
                extras=create_extras(
                    location, url_to_modified_harvest[location], "new"
                ),
                guid=guid,
            )
            obj.save()
            ids.append(obj.id)

        for location in change:
            obj = HarvestObject(
                job=harvest_job,
                extras=create_extras(
                    location, url_to_modified_harvest[location], "change"
                ),
                guid=url_to_ids[location][0],
                package_id=url_to_ids[location][1],
            )
            obj.save()
            ids.append(obj.id)

        for location in delete:
            obj = HarvestObject(
                job=harvest_job,
                extras=create_extras("", "", "delete"),
                guid=url_to_ids[location][0],
                package_id=url_to_ids[location][1],
            )
            model.Session.query(HarvestObject).filter_by(
                guid=url_to_ids[location][0], harvest_source_id=harvest_job.source.id
            ).update({"current": False}, False)

            obj.save()
            ids.append(obj.id)

        if len(ids) > 0:
            log.debug(
                f"{len(ids)} objects sent to the next stage: {len(new)} new, {len(change)} change, {len(delete)} delete"
            )
            return ids
        else:
            if config.get("ckan.harvest.status_mail.all", False):
                self._save_gather_error("No records to change", harvest_job)
            else:
                log.debug("No records to change")
            return []
