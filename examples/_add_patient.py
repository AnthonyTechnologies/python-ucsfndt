from src.ucsfndt.redcap.humandatabase.humanneuroredcap import HumanNeuroRedcap
neuro_database = HumanNeuroRedcap()

id_ = neuro_database.add_patient(mrn="", first_name="", last_name="")

print(id_)
