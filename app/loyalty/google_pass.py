"""Google Wallet save link for the store's pre-approved loyalty class.

Produces a static membership QR pass ("Scan at checkout") with no points
balance or customer contact fields.
"""
import json
import re
import time
from pathlib import Path
from urllib.parse import urlsplit

import jwt

CLASS_ID = re.compile(r'[0-9]+\.[A-Za-z0-9_.-]+')
SERIAL = re.compile(r'[0-9a-f]{32}')
CODE = re.compile(r'[A-Z0-9]{8,64}')


class GooglePassError(ValueError):
    pass


def configured(settings):
    """True when Google Wallet class ID and service-account key file are present."""
    class_id = getattr(settings, 'loyalty_google_class_id', '') or ''
    path = getattr(settings, 'loyalty_google_credentials_path', '') or ''
    return bool(CLASS_ID.fullmatch(class_id) and path and Path(path).is_file())


def save_link(settings, serial, code):
    """RS256-signed Google Wallet Save URL for one static membership card."""
    if not configured(settings):
        raise GooglePassError('google_wallet_unavailable')
    if not SERIAL.fullmatch(serial or '') or not CODE.fullmatch(code or ''):
        raise GooglePassError('invalid_card')
    origin = urlsplit(getattr(settings, 'loyalty_card_base_url', '') or '').hostname
    if not origin:
        raise GooglePassError('google_wallet_origin_invalid')
    try:
        creds = json.loads(Path(settings.loyalty_google_credentials_path).read_text(encoding='utf-8'))
    except (OSError, ValueError) as exc:
        raise GooglePassError('google_wallet_credentials_unreadable') from exc
    if not isinstance(creds, dict) or creds.get('type') != 'service_account':
        raise GooglePassError('google_wallet_credentials_invalid')
    email = creds.get('client_email')
    private_key = creds.get('private_key')
    if not isinstance(email, str) or not email or not isinstance(private_key, str) or not private_key:
        raise GooglePassError('google_wallet_credentials_invalid')
    from cryptography.hazmat.primitives.asymmetric import rsa
    from cryptography.hazmat.primitives.serialization import load_pem_private_key
    try:
        parsed_key = load_pem_private_key(private_key.encode('utf-8'), password=None)
    except (ValueError, TypeError) as exc:
        raise GooglePassError('google_wallet_credentials_invalid') from exc
    if not isinstance(parsed_key, rsa.RSAPrivateKey):
        raise GooglePassError('google_wallet_credentials_invalid')
    class_id = settings.loyalty_google_class_id
    obj = {
        'id': class_id.split('.')[0] + '.' + serial,
        'classId': class_id,
        'state': 'ACTIVE',
        'barcode': {'type': 'QR_CODE', 'value': code},
        'textModulesData': [
            {'id': 'checkout', 'header': 'At the register', 'body': 'Show this code before you pay.'},
        ],
    }
    claims = {
        'iss': email,
        'aud': 'google',
        'typ': 'savetowallet',
        'iat': int(time.time()),
        'origins': [origin],
        'payload': {'loyaltyObjects': [obj]},
    }
    try:
        signed = jwt.encode(claims, parsed_key, algorithm='RS256')
    except (jwt.PyJWTError, ValueError, TypeError) as exc:
        raise GooglePassError('google_wallet_signing_failed') from exc
    return 'https://pay.google.com/gp/v/save/' + signed
