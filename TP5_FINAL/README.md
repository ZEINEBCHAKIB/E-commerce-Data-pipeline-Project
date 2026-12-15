# TP5 – Conduire une mission complète d'audit SI (CASI S3 – M235) – Dossier FINAL

Organisation auditée : AtlasServices (PME fictive, mandat pédagogique M235-05). Toutes les données métier sont synthétiques ; les IP 192.0.2.x sont documentaires et n'ont jamais été scannées.
Dossier produit le 15/12/2026. Étudiant(s) et enseignant : à compléter sur les pages de garde.

## 1. Livrables

| N° | Fichier | Contenu |
|---|---|---|
| 1 | `Lettre_de_mission.docx` / `.pdf` | Commanditaire, objectifs vérifiables, actifs, période, exclusions, critères, interlocuteurs, confidentialité, livrables, autorisations, responsabilités, hors périmètre, indépendance (Phase 1). |
| 2 | `A12_Programme_audit.xlsx` | Programme K1–K6 (+ K7) : population, sélection, procédure/source, preuve attendue ; plan ≠ programme (Phase 2). |
| 3 | `A13_Collecte_des_preuves.xlsx` | Registre de 20 preuves E01–E20 : date ou absence de date, méthode, observation, limite, emplacement, SHA256. |
| 4 | `A14_Constats_et_actions.xlsx` | 7 constats (C1–C7) + 1 observation (O1) : critère, fait, preuves, statut, cause, risque, I, V, score `=I*J`, actions, pilote, échéance, retest, décision (+ colonnes ajoutées : limites, justification I/V, niveau, recommandation, correction immédiate, action sur la cause, preuve attendue). |
| 5 | `A16_Journal_des_operations.docx` / `.pdf` | Opérations réelles, non exécutées, secours et simulations T1–T4. |
| 6 | `A19_Grille_audit.xlsx` | Grille C / NC / PI / NA avec justification. |
| 7 | `Rapport_final_TP5.pdf` (+ `.docx`) | Rapport A17 : 5 pages dont la page de garde. |
| 8 | `Journal_restitution_contradictoire.docx` / `.pdf` | Script de 3 minutes, réponses A18, état initial / correction / efficacité, désaccord motivé. |
| 9 | `Captures_Wireshark/` | W00–W04 (PNG, interface Wireshark), W05 (sorties TShark), `SHA256_captures.txt`. |
| 10 | `README.md` | Ce fichier. |
| + | `Dossier_reponses_phases_1-6.docx` / `.pdf` | Réponses détaillées à chaque question du sujet, avec calculs. |
| + | `CSV_completes/` | A12, A13, A14, A16 et A19 complétés au format CSV d'origine (UTF-8, séparateur `;`). |
| + | `Travail/controle_integrite_2026-12-15.txt` | Résultat de `sha256sum -c SHA256_originaux.txt`. |

Les modèles originaux (colonnes et ordre de A12, A13, A14, A16, A19 ; plan A17) ont été conservés. Les fichiers originaux du kit n'ont pas été modifiés (21/21 empreintes conformes avant et après le travail).

## 2. Principaux résultats

| Constat | Critère | Statut | R = I × V | Retest du 01/12/2026 |
|---|---|---|---|---|
| C1 Accès VPN : taux de respect 3/5 = 60 % ; D02 révoqué en 72 h ; D04 actif à l'arrêté (≥ 130 h) | K1 | NC | 4 × 4 = 16 (élevé) | Partiel : 3/3 = 100 % sur les nouveaux départs ; 3/4 = 75 % avec D04 |
| C2 Restauration : RTO 5 h > 4 h ; RPO 16 h ≤ 24 h ; un seul test | K2 | NC | 4 × 3 = 12 (élevé) | Partiel : 3 h / 12 h sur un seul test |
| C3 HTTP /status en clair (A03 trames 6-7, P01, T4) | K3 | NC | 3 × 3 = 9 (modéré) | Partiel : redirection sur un poste, autres routes non testées |
| C4 TLS ancien, aucune exception (P02, V1, T1) | K4 | NC | 4 × 3 = 12 (élevé) | Non vérifié : ticket seulement |
| C5 Partage S4 | K5 | PI | non évalué | Non vérifié |
| C6 Correctifs S4 | K6 | PI | non évalué | Non vérifié (R5 : aucune pièce) |
| C7 Suivi des actions | K7 | NC | 3 × 3 = 9 (modéré) | – |
| O1 Version exposée (V5) | aucun | NA | – | – |

Wireshark (A03) : 7 trames ; IP 192.0.2.10 / .53 / .20 ; DNS www.atlas.test → 192.0.2.20 (trames 1-2) ; poignée de main TCP SYN / SYN-ACK / ACK (trames 3-5) ; GET /status → 200 OK en clair (trames 6-7).

## 3. Réel, fictif et simulé

- **Réel** : contrôle d'intégrité SHA256 ; lecture hors ligne de A03 avec Wireshark 4.2.2 et TShark 4.2.2. Ces outils ont été installés depuis le dépôt Ubuntu dans le conteneur d'analyse, car le poste préparé n'était pas disponible. Les captures d'écran ont été prises sur un affichage virtuel. Aucune interface de capture n'a été utilisée.
- **Fictif** : A04 (alertes « Nessus » simulées), A09 (pièces de scénario).
- **Simulé** : A10 (T1–T4, version « non fournie ») ; A20 (reconstitution de console, ce n'est pas une sortie réelle).

## 4. Opérations non exécutées et raisons

- **Nessus** : aucun scan. La fiche A15 n'est pas signée et tous ses champs sont vides. De plus, Nessus n'était pas disponible et aucun résultat de VM prévalidé n'a été fourni. Les captures N01/N02 ne sont donc pas produites.
- **Metasploit** : la console n'était pas disponible, d'où l'utilisation du secours A20. Aucune commande n'a été réellement saisie, et la capture M01 n'est pas produite. Aucun module, payload, cible ou test réseau n'a été utilisé.
- **Jeu de rôle contradictoire** : il reste à jouer à l'oral. Le journal fournit le script et les réponses A18. La date, l'heure et les participants sont à compléter.

## 5. Manipulations restant à effectuer en séance

1. Sur le poste préparé : `msfconsole`, puis `version`, `help`, `show auxiliary`, `show exploits`, `exit`. Relever la version affichée, prendre la capture M01 et compléter la ligne J05 de A16 en mode « réel ».
2. Nessus, seulement si l'enseignant signe A15 : consulter le résultat de la VM saine prévalidée ou lancer le scan limité préconfiguré. Prendre N01/N02 et les journaliser séparément du dossier A04.
3. Jouer la restitution de 3 minutes, puis compléter les signatures et la date.
4. Compléter les noms (étudiants, enseignant) et la date de la lettre de mission.

## 6. Éléments impossibles à vérifier (limites)

- L'exhaustivité de l'extraction RH A05 et l'utilisation réelle du compte VPN D04 (journaux non fournis).
- La date de révocation de D04 au retest (non fournie dans A11).
- L'identité du point restauré par B02 : 16 h ne correspond pas à B01, qui aurait 30 à 35 h. La fréquence mensuelle des tests n'est pas démontrée non plus.
- L'état réel au 15/11/2026 du flux HTTP : A03 est une trace historique du 11/10/2025 ; P01 est fictif et T4 est simulé.
- La version TLS exacte, la configuration approuvée, le besoin métier et la segmentation du partage S4, ainsi que l'état des correctifs de S4.
- La réalité de la correction TLS (R4 : ticket seulement) et l'avancement de l'analyse des correctifs (R5).
