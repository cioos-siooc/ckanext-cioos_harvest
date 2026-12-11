"""Infer CIOOS EOVs from free-text keywords or CF standard names.

CF standard names map through cioos-commons' eovs/standard_names.json
(vendored as ckanext/cioos_harvest/eovs/standard_names.json and kept up to
date by cioos-ckan-docker-base's sync-cioos-commons workflow).

For remote catalogues that don't tag EOVs (e.g. open.canada.ca), a keyword
counts only when the *whole* keyword (or one segment of a ``A > B`` / ``A/B``
path) is one of the terms below, ignoring case, accents and a leading French
article. Matching inside longer keywords was tried and rejected: "Fish
farming", "Sea Level Pressure" and "Télémétrie acoustique" are not EOV data.
"""

import json
import re
import unicodedata
from pathlib import Path

# EOV value (cioos-commons eov.json) -> English and French keyword terms.
EOV_KEYWORDS = {
    "oxygen": [
        "dissolved oxygen",
        "oxygen",
        "hypoxia",
        "oxygène dissous",
        "oxygène",
        "hypoxie",
    ],
    "nutrients": [
        "nutrients",
        "nitrate",
        "nitrite",
        "phosphate",
        "silicate",
        "ammonium",
        "nutriments",
        "éléments nutritifs",
        "sels nutritifs",
    ],
    "inorganicCarbon": [
        "inorganic carbon",
        "dissolved inorganic carbon",
        "alkalinity",
        "total alkalinity",
        "pco2",
        "ocean acidification",
        "carbonate chemistry",
        "carbone inorganique",
        "alcalinité",
        "acidification des océans",
    ],
    "dissolvedOrganicCarbon": [
        "dissolved organic carbon",
        "dissolved organic matter",
        "carbone organique dissous",
    ],
    "seaSurfaceHeight": [
        "sea surface height",
        "sea level",
        "water level",
        "tides",
        "tide gauge",
        "niveau de la mer",
        "niveau d'eau",
        "marées",
        "marégraphe",
    ],
    "seaIce": [
        "sea ice",
        "ice cover",
        "ice thickness",
        "glace de mer",
        "couverture de glace",
        "épaisseur de glace",
    ],
    "seaState": [
        "sea state",
        "waves",
        "ocean waves",
        "wave height",
        "état de la mer",
        "vagues",
        "vagues océaniques",
        "hauteur des vagues",
    ],
    "seaSurfaceSalinity": [
        "sea surface salinity",
        "surface salinity",
        "salinité de surface",
        "salinité de surface de la mer",
    ],
    "seaSurfaceTemperature": [
        "sea surface temperature",
        "surface temperature",
        "température de surface",
        "température de surface de la mer",
    ],
    "subSurfaceSalinity": [
        "subsurface salinity",
        "salinity",
        "water salinity",
        "conductivity",
        "salinité",
        "conductivité",
    ],
    "subSurfaceTemperature": [
        "subsurface temperature",
        "water temperature",
        "ocean temperature",
        "bottom temperature",
        "sea bottom temperature",
        "temperature profile",
        "température de l'eau",
        "température de fond",
        "température des océans",
    ],
    "surfaceCurrents": ["surface currents", "courants de surface"],
    "subSurfaceCurrents": [
        "subsurface currents",
        "ocean currents",
        "currents",
        "current velocity",
        "adcp",
        "courants océaniques",
        "courants",
    ],
    "particulateMatter": [
        "particulate matter",
        "suspended particulate matter",
        "suspended sediment",
        "turbidity",
        "matière particulaire",
        "matière particulaire en suspension",
        "turbidité",
    ],
    "stableCarbonIsotopes": [
        "stable isotopes",
        "carbon isotopes",
        "isotopes stables",
    ],
    "phytoplanktonBiomassAndDiversity": [
        "phytoplankton",
        "chlorophyll",
        "chlorophyll a",
        "harmful algal blooms",
        "phytoplancton",
        "chlorophylle",
        "chlorophylle a",
        "proliférations d'algues nuisibles",
    ],
    "zooplanktonBiomassAndDiversity": [
        "zooplankton",
        "krill",
        "copepods",
        "ichthyoplankton",
        "zooplancton",
        "copépodes",
        "ichtyoplancton",
    ],
    "fishAbundanceAndDistribution": [
        "fish abundance and distribution",
        "fish",
        "fish abundance",
        "fish distribution",
        "groundfish",
        "pelagic fish",
        "stock assessment",
        "poisson",
        "poissons",
        "poissons de fond",
        "évaluation des stocks",
    ],
    "seaTurtlesAbundanceAndDistribution": [
        "sea turtles",
        "turtles",
        "tortues de mer",
        "tortues marines",
    ],
    "seabirdsAbundanceAndDistribution": [
        "seabirds",
        "marine birds",
        "oiseaux de mer",
        "oiseaux marins",
    ],
    "marineMammalsAbundanceAndDistribution": [
        "marine mammal abundance and distribution",
        "marine mammals",
        "whales",
        "cetaceans",
        "seals",
        "dolphins",
        "porpoises",
        "mammifères marins",
        "baleines",
        "cétacés",
        "phoques",
        "dauphins",
        "marsouins",
    ],
    "hardCoralCoverAndComposition": ["corals", "coral", "coraux", "corail"],
    "seagrassCoverAndComposition": [
        "seagrass",
        "eelgrass",
        "zostera",
        "zostera marina",
        "zostère",
        "zostère marine",
        "herbiers marins",
    ],
    "macroalgalCanopyCoverAndComposition": [
        "kelp",
        "macroalgae",
        "seaweed",
        "varech",
        "macroalgues",
        "algues marines",
    ],
    "invertebrateAbundanceAndDistribution": [
        "invertebrates",
        "benthic invertebrates",
        "crustaceans",
        "molluscs",
        "sponges",
        "sponge",
        "sea pen",
        "invertébrés",
        "crustacés",
        "mollusques",
        "éponges",
    ],
    "microbeBiomassAndDiversity": [
        "microbe biomass and diversity",
        "microbes",
        "bacteria",
        "archaea",
        "bactéries",
        "archaebactéries",
    ],
    "oceanColour": ["ocean colour", "ocean color", "couleur de l'océan"],
    "oceanSound": [
        "ocean sound",
        "underwater noise",
        "ocean acoustics",
        "passive acoustic monitoring",
        "bruit sous-marin",
        "surveillance acoustique passive",
    ],
    "marineDebris": [
        "marine debris",
        "marine litter",
        "microplastics",
        "débris marins",
        "déchets marins",
        "microplastiques",
    ],
    "oceanBottomPressure": ["bottom pressure", "pression au fond"],
    "transientTracers": ["transient tracers", "traceurs transitoires"],
}

_ARTICLE = re.compile(r"^(?:la |le |les |l')")
_SEGMENT_SEPARATORS = re.compile(r"[>/]")


def _normalise(text):
    text = unicodedata.normalize("NFKD", text).encode("ascii", "ignore").decode()
    text = " ".join(re.sub(r"[^a-z0-9']+", " ", text.lower()).split())
    return _ARTICLE.sub("", text)


_TERM_TO_EOV = {
    _normalise(term): eov for eov, terms in EOV_KEYWORDS.items() for term in terms
}


def eovs_from_keywords(keywords):
    """Return the EOVs (in first-seen order) that ``keywords`` name.

    ``keywords`` is a ``{lang: [keyword, ...]}`` dict or a flat list.
    """
    if isinstance(keywords, dict):
        keywords = [k for tags in keywords.values() for k in tags or []]
    eovs = {}
    for keyword in keywords or []:
        for segment in _SEGMENT_SEPARATORS.split(str(keyword)):
            eov = _TERM_TO_EOV.get(_normalise(segment))
            if eov:
                eovs[eov] = None
    return list(eovs)


_STANDARD_NAMES_FILE = Path(__file__).parent.parent / "eovs" / "standard_names.json"
_STANDARD_NAME_TO_EOVS = None


def eovs_from_standard_names(standard_names):
    """Return the EOVs (in first-seen order) of ``standard_names``.

    A standard name can belong to several EOVs (e.g.
    sea_water_electrical_conductivity is both subSurfaceSalinity and
    subSurfaceTemperature): all are kept.
    """
    global _STANDARD_NAME_TO_EOVS
    if _STANDARD_NAME_TO_EOVS is None:
        mapping = {}
        eov_names = json.loads(_STANDARD_NAMES_FILE.read_text(encoding="utf-8"))
        for eov, names in eov_names.items():
            for name in names:
                mapping.setdefault(name, []).append(eov)
        _STANDARD_NAME_TO_EOVS = mapping
    eovs = {}
    for name in standard_names or []:
        for eov in _STANDARD_NAME_TO_EOVS.get(name.strip(), []):
            eovs[eov] = None
    return list(eovs)
