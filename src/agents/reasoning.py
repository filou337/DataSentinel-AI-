"""Raisonnement hors ligne : faits relevés -> hypothèses -> recommandations.

Déterministe et explicable : chaque règle ci-dessous est un schéma de diagnostic
qu'un opérateur appliquerait. Un LLM pourra plus tard remplacer ce module derrière la
même interface ; il restera soumis au même garde-fou (src/agents/report.py).

`Evidence` associe des clés de preuve aux identifiants de faits (F1, F2...) et garde
quelques valeurs de contexte utiles à la rédaction.
"""

from __future__ import annotations

from dataclasses import dataclass, field

from src.agents.report import Hypothesis, Recommendation

REASONER_NAME = "offline-rules-v1"


@dataclass
class Evidence:
    facts: dict[str, str] = field(default_factory=dict)  # clé de preuve -> id de fait
    ctx: dict = field(default_factory=dict)

    def has(self, *keys: str) -> bool:
        return all(k in self.facts for k in keys)

    def ids(self, *keys: str) -> list[str]:
        return [self.facts[k] for k in keys if k in self.facts]


@dataclass
class _Builder:
    fallback: list[str]  # fait « incident », toujours présent : une hypothèse n'est jamais sans appui
    hypotheses: list[Hypothesis] = field(default_factory=list)
    recommendations: list[Recommendation] = field(default_factory=list)

    def hyp(self, statement: str, confidence: str, supported_by: list[str]) -> str:
        hid = f"H{len(self.hypotheses) + 1}"
        self.hypotheses.append(Hypothesis(id=hid, statement=statement, confidence=confidence, supported_by=supported_by or self.fallback))
        return hid

    def rec(self, action: str, kind: str, addresses: list[str]) -> None:
        self.recommendations.append(Recommendation(
            id=f"A{len(self.recommendations) + 1}", action=action, kind=kind,
            requires_approval=kind != "verification", addresses=addresses,
        ))


def reason(ev: Evidence) -> tuple[list[Hypothesis], list[Recommendation]]:
    b = _Builder(fallback=ev.ids("incident"))
    c = ev.ctx
    rerun = f"Relancer les traitements depuis l'étape en cause (`rerun {c.get('incident_label')} --by <opérateur>`), puis vérifier volumes et contrôles qualité."

    # --- Intégrité référentielle ---
    if c.get("dimension") == "integrity" and ev.has("fk_reference"):
        ref, ref_src = c["ref_dataset"], c.get("ref_source", "la source de référence")
        sync = ev.ids("ref_freshness_failed", "ref_ingest_issue")
        if sync:
            confidence = "high" if len(sync) == 2 or ev.has("lineage_dependency") else "medium"
            h = b.hyp(
                f"Désynchronisation entre {c['dataset']} et {ref} : les lignes en échec référencent des identifiants créés "
                f"après la dernière extraction {ref_src} exploitable.",
                confidence, ev.ids("quality_result", "fk_reference", "ref_freshness_failed", "ref_ingest_issue", "lineage_dependency"),
            )
            b.rec(f"Vérifier l'heure et le contenu de la dernière extraction {ref_src} déposée.", "verification", [h])
            b.rec(f"Rechercher les identifiants en échec (exemples : {', '.join(c.get('sample_keys', [])[:5])}) dans une extraction {ref_src} à jour.", "verification", [h])
            b.rec(f"Obtenir une extraction {ref_src} à jour, la réingérer, puis rejouer les contrôles : les lignes en quarantaine doivent en sortir.", "remediation", [h])
            b.rec(f"Prévention : contrôler la fraîcheur de {ref} avant les contrôles d'intégrité qui en dépendent, pour signaler la cause plutôt que le symptôme.", "remediation", [h])
        else:
            h = b.hyp(
                f"Référentiel {ref} incomplet ou identifiants erronés dans {c['dataset']} : aucun retard ni échec de {ref_src} n'est observé.",
                "medium", ev.ids("quality_result", "fk_reference"),
            )
            b.rec(f"Transmettre les identifiants en échec au responsable {c.get('steward', 'du jeu de données')} pour contrôle à la source.", "verification", [h])

    # --- Fraîcheur ---
    if c.get("dimension") == "freshness":
        h = b.hyp(f"L'extraction {c.get('source', '')} n'a pas été rafraîchie dans le délai attendu (retard ou échec côté source).",
                  "high", ev.ids("quality_result", "ingest_history"))
        b.rec(f"Vérifier auprès de l'équipe source la dernière extraction {c.get('source', '')} et son horaire de dépôt.", "verification", [h])
        if ev.has("related_incidents"):
            b.hyp(f"Ce retard est probablement la cause des incidents liés {', '.join(c['related_labels'])} : "
                  "des contrôles d'intégrité s'appuient sur ce référentiel.", "medium", ev.ids("related_incidents", "lineage_dependency"))
        b.rec(f"Obtenir une extraction {c.get('source', '')} à jour : relancer avec le même fichier ne changerait rien. "
              f"Une fois le fichier déposé, `rerun {c.get('incident_label')} --by <opérateur>` puis vérifier que les incidents liés se résolvent.",
              "remediation", [h])

    # --- Autres anomalies de données ---
    if c.get("dimension") in ("completeness", "validity", "uniqueness", "consistency", "accuracy"):
        degraded = c.get("trend") == "increase"
        h = b.hyp(
            f"Anomalie de saisie ou d'extraction à la source sur {c['dataset']}.{c['column']}"
            + (", en dégradation par rapport au contrôle précédent." if degraded else "."),
            "medium" if degraded else "low", ev.ids("quality_result", "trend"),
        )
        b.rec(f"Transmettre les exemples ({', '.join(c.get('sample_keys', [])[:5])}) à {c.get('steward', 'au responsable')} pour correction à la source.", "verification", [h])

    # --- Échecs de run ---
    code = c.get("error_code")
    if code == "SOURCE_FILE_MISSING":
        recurrent = c.get("recurrent_failures", False)
        h = b.hyp(
            "Problème récurrent de dépôt du fichier source : horaire ou contrat d'interface à revoir." if recurrent
            else "Fichier source non déposé à l'heure : retard ou échec ponctuel de l'extraction côté source.",
            "high" if ev.has("error_logs") else "medium", ev.ids("incident", "error_logs", "run_history"),
        )
        b.rec("Vérifier la présence du fichier dans la zone de dépôt et l'heure d'extraction annoncée par la source.", "verification", [h])
        b.rec(rerun, "remediation", [h])
        if recurrent:
            b.rec("Revoir avec le Data Owner l'horaire de dépôt et le délai de relance automatique.", "remediation", [h])
    elif code == "SCHEMA_MISMATCH":
        h = b.hyp("Changement de format côté source (colonne renommée, ajoutée ou supprimée).", "high", ev.ids("incident", "error_logs"))
        b.rec("Comparer l'en-tête du fichier reçu au contrat config/datasets.yaml.", "verification", [h])
        b.rec("Faire valider le nouveau format par le Data Owner avant de mettre à jour le contrat et le catalogue.", "remediation", [h])
    elif code == "UPSTREAM_MISSING":
        h = b.hyp("Problème d'ordonnancement : l'étape a tourné avant que sa table amont n'existe.", "high", ev.ids("incident", "error_logs"))
        b.rec(rerun, "remediation", [h])
    elif code == "VOLUME_DROP":
        h = b.hyp("Extraction partielle : le fichier reçu ne contient qu'une partie des données habituelles.", "medium", ev.ids("incident", "run_history"))
        b.rec("Comparer le nombre de lignes du fichier avec le volume annoncé par la source.", "verification", [h])
        b.rec("Obtenir une extraction complète puis relancer l'ingestion.", "remediation", [h])
    elif code == "UNEXPECTED_ERROR":
        h = b.hyp("Erreur de code ou d'environnement non anticipée.", "low", ev.ids("incident", "error_logs"))
        b.rec("Analyser le message d'erreur et reproduire le run en environnement de test.", "verification", [h])

    if not b.hypotheses:  # aucun schéma connu : on le dit, sans inventer de cause
        h = b.hyp("Aucun schéma de diagnostic connu ne s'applique : investigation manuelle nécessaire.", "low", ev.ids("incident"))
        b.rec("Analyser manuellement les faits relevés ci-dessus.", "verification", [h])
    return b.hypotheses, b.recommendations
