import os
import tempfile
import unittest
from datetime import datetime, timedelta, timezone


class TestAuthRegisterValidation(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        db_fd, cls.db_path = tempfile.mkstemp(suffix=".db")
        os.close(db_fd)
        os.environ["DATABASE_URL"] = f"sqlite:///{cls.db_path}"
        os.environ["JWT_SECRET_KEY"] = "test-secret"

        from app import create_app
        from app.db import db

        cls.app = create_app()
        cls.db = db
        cls.client = cls.app.test_client()

    @classmethod
    def tearDownClass(cls):
        if os.path.exists(cls.db_path):
            os.remove(cls.db_path)

    def setUp(self):
        with self.app.app_context():
            self.db.drop_all()
            self.db.create_all()

    def test_admin_create_user_and_first_login(self):
        from cryptography.hazmat.primitives import serialization
        from cryptography.hazmat.primitives.asymmetric import rsa
        from flask_jwt_extended import create_access_token
        from app.models.admin_model import AdminUser
        from app.models.profile_model import Profile
        from app.models.user_model import User
        from app.services.auth_service import create_admin_managed_user

        url = "/admin/api/users"
        account = {"username": "new.person", "password": "Validpass9!"}
        self.assertEqual(self.client.post(url, json=account).status_code, 401)
        with self.app.app_context():
            admin = create_admin_managed_user("operator", "Pass1234!")
            headers = {"Authorization": "Bearer " + create_access_token(identity=admin.username)}
            self.assertEqual(self.client.post(url, headers=headers, json=account).status_code, 403)
            self.db.session.add(AdminUser(user_id=admin.id))
            self.db.session.commit()

        for invalid in [{}, dict(account, username="bad name"), dict(account, password="a")]:
            self.assertEqual(self.client.post(url, headers=headers, json=invalid).status_code, 400)
        result = self.client.post(url, headers=headers, json=account)
        self.assertEqual(result.status_code, 201, result.data)
        self.assertEqual(self.client.post(url, headers=headers, json=account).status_code, 409)
        with self.app.app_context():
            user = User.query.filter_by(username=account["username"]).one()
            self.assertEqual(result.json, {"user": {"id": user.id, "username": user.username}})
            self.assertTrue(user.referral_code)
            self.assertFalse(user.public_key)
            self.assertNotEqual(user.password_hash, account["password"])
            self.assertFalse(AdminUser.query.filter_by(user_id=user.id).first())
            self.assertEqual(Profile.query.filter_by(user_id=user.id).one().name, user.username)

        login = self.client.post("/api/auth/login", json=account)
        self.assertEqual(login.status_code, 200, login.data)
        session = {"Authorization": "Bearer " + login.json["access_token"]}
        key = rsa.generate_private_key(public_exponent=65537, key_size=2048).public_key()
        pem = key.public_bytes(serialization.Encoding.PEM, serialization.PublicFormat.SubjectPublicKeyInfo)
        result = self.client.post("/api/auth/keys/replace", headers=session,
                                  json={"public_key": pem.decode(), "expected_public_key": None})
        self.assertEqual(result.status_code, 200, result.data)
        self.assertTrue(self.client.get("/api/auth/keys/status", headers=session).json["has_public_key"])

    def test_register_rejects_missing_password(self):
        response = self.client.post(
            "/api/auth/register",
            json={
                "username": "user_without_password",
                "public_key": "pub_key_value"
            }
        )
        self.assertEqual(response.status_code, 400)
        self.assertEqual(response.get_json()["error"], "Missing fields")

    def test_register_rejects_missing_public_key(self):
        response = self.client.post(
            "/api/auth/register",
            json={
                "username": "user_without_pubkey",
                "password": "pass123"
            }
        )
        self.assertEqual(response.status_code, 400)
        self.assertEqual(response.get_json()["error"], "Missing fields")

    def test_register_rejects_blank_public_key(self):
        response = self.client.post(
            "/api/auth/register",
            json={
                "username": "user_with_blank_pubkey",
                "password": "pass123",
                "public_key": "   "
            }
        )
        self.assertEqual(response.status_code, 400)
        self.assertEqual(response.get_json()["error"], "Missing fields")

    def test_pending_registration_is_expired_handles_mixed_timezone_awareness(self):
        from app.models.pending_registration_model import PendingRegistration

        pending = PendingRegistration(
            registration_id="reg-1",
            username="pending_user",
            password_hash="hash",
            public_key="pub",
            name="Pending User",
            expires_at=datetime.now(timezone.utc) - timedelta(seconds=5),
        )

        self.assertTrue(pending.is_expired(datetime.now()))

    def test_pending_registration_seconds_until_expiry_handles_mixed_timezone_awareness(self):
        from app.models.pending_registration_model import PendingRegistration

        pending = PendingRegistration(
            registration_id="reg-2",
            username="pending_user_2",
            password_hash="hash",
            public_key="pub",
            name="Pending User 2",
            expires_at=datetime.now(timezone.utc) + timedelta(seconds=90),
        )

        remaining = pending.seconds_until_expiry(datetime.now())
        self.assertGreaterEqual(remaining, 1)


if __name__ == "__main__":
    unittest.main()

