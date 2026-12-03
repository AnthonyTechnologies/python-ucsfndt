import secrets
import string
import uuid

valid_chars = string.ascii_uppercase + string.digits

def create_ucsf_id() -> tuple[str, str]:
    """Create UCSF ID and GUID.

    Returns:
        UCSF ID
        UCSF GUID
    """
    return "".join(secrets.choice(valid_chars) for _ in range(4)), str(uuid.uuid4().hex)
