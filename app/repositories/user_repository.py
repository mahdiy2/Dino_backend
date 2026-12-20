from app.models.user_model import User
from app.db import db
from app.repositories.profile_repository import create_profile_for_user

def get_by_username(username: str, *, refresh=False):
    query = User.query.filter_by(username=username)
    return (query.populate_existing() if refresh else query).first()


def lock_for_token_issue(username: str):
    # Refresh the identity map after JWT validation and hold through signing.
    return User.query.filter_by(username=username).populate_existing().with_for_update(read=True).first()


def get_by_referral_code(referral_code: str):
    return User.query.filter_by(referral_code=referral_code).first()


def update_public_key(username: str, public_key: str) -> bool:
    user = get_by_username(username)
    if not user:
        return False

    user.public_key = public_key
    db.session.commit()
    return True


def replace_public_key(username: str, expected_key: str | None, public_key: str) -> bool:
    expected_key = expected_key if expected_key is not None else ""
    changed = User.query.filter_by(
        username=username, public_key=expected_key, is_suspended=False,
    ).update({User.public_key: public_key}, synchronize_session=False)
    db.session.commit()
    return changed == 1


def get_by_username_for_key_check(username: str):
    return User.query.filter_by(username=username).populate_existing().with_for_update().first()


def create_user(
    username,
    password_hash,
    public_key,
    name=None,
    referral_code=None,
    device_id=None,
    referred_by_user_id=None,
    *,
    auto_commit=True,
):
    user = User(
        username=username,
        password_hash=password_hash,
        public_key=public_key,
        referral_code=referral_code,
        device_id=device_id,
        referred_by_user_id=referred_by_user_id,
    )
    db.session.add(user)
    db.session.flush()

    create_profile_for_user(
        user_id=user.id,
        name=(name or username).strip(),
    )

    if auto_commit:
        db.session.commit()
    return user


def update_device_id(username: str, device_id: str | None) -> bool:
    user = get_by_username(username)
    if not user:
        return False

    user.device_id = device_id
    db.session.commit()
    return True
