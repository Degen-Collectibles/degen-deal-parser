"""Apple Wallet pass for a rewards card. Unavailable until Apple settings exist.

A pass is a zip of pass.json, the images, a manifest of SHA-1 hashes and a
detached PKCS#7 signature over that manifest made with the Pass Type ID
certificate. The QR identifies the member to the register.
"""
import hashlib
import io
import json
import os
import re
from datetime import datetime, timezone
from pathlib import Path
import zipfile

MIME = 'application/vnd.apple.pkpass'
TEAM = re.compile(r'[A-Z0-9]{10}')
PASS_TYPE = re.compile(r'pass\.[A-Za-z0-9-]+(\.[A-Za-z0-9-]+)+')
FILES = ('loyalty_apple_pass_cert_path', 'loyalty_apple_pass_key_path', 'loyalty_apple_wwdr_cert_path')
ORGANISATION = 'Degen Collectibles'
ARTWORK = Path(__file__).with_name('pass_art')
IMAGE_NAMES = tuple(f'{image}{suffix}.png' for image in ('icon', 'strip') for suffix in ('', '@2x', '@3x'))


class ApplePassError(ValueError):
    pass


def gates(settings):
    """Reasons an Apple pass cannot be made; empty when it can."""
    reasons = []
    if not TEAM.fullmatch(getattr(settings, 'loyalty_apple_team_id', '') or ''):
        reasons.append('apple_team_id_unset')
    if not PASS_TYPE.fullmatch(getattr(settings, 'loyalty_apple_pass_type_id', '') or ''):
        reasons.append('apple_pass_type_id_unset')
    if not all(os.path.isfile(getattr(settings, name, '') or '') for name in FILES):
        reasons.append('apple_certificates_unset')
    return reasons


def _read(path):
    with open(path, 'rb') as handle:
        return handle.read()


def _certificate(path):
    from cryptography import x509
    data = _read(path)
    if data.lstrip().startswith(b'-----BEGIN CERTIFICATE-----'):
        return x509.load_pem_x509_certificate(data)
    return x509.load_der_x509_certificate(data)


def _credentials(settings):
    """Signing certificate, key and Apple's intermediate, checked against the settings."""
    from cryptography.exceptions import InvalidSignature, UnsupportedAlgorithm
    from cryptography.hazmat.primitives.serialization import load_pem_private_key
    from cryptography.x509.oid import NameOID
    try:
        certificate = _certificate(settings.loyalty_apple_pass_cert_path)
        intermediate = _certificate(settings.loyalty_apple_wwdr_cert_path)
        password = settings.loyalty_apple_pass_key_password.get_secret_value().encode() or None
        key = load_pem_private_key(_read(settings.loyalty_apple_pass_key_path), password)
    except (OSError, ValueError, TypeError) as exc:
        raise ApplePassError('apple_certificates_unreadable') from exc

    def field(oid):
        found = certificate.subject.get_attributes_for_oid(oid)
        return found[0].value if found else None
    # A certificate for another pass type or team makes a pass iPhones silently refuse.
    if field(NameOID.USER_ID) != settings.loyalty_apple_pass_type_id:
        raise ApplePassError('apple_certificate_pass_type_mismatch')
    if field(NameOID.ORGANIZATIONAL_UNIT_NAME) != settings.loyalty_apple_team_id:
        raise ApplePassError('apple_certificate_team_mismatch')
    if certificate.public_key().public_numbers() != key.public_key().public_numbers():
        raise ApplePassError('apple_certificate_key_mismatch')
    now = datetime.now(timezone.utc)
    if any(not cert.not_valid_before_utc <= now <= cert.not_valid_after_utc for cert in (certificate, intermediate)):
        raise ApplePassError('apple_certificate_outside_validity_period')
    try:
        certificate.verify_directly_issued_by(intermediate)
    except (InvalidSignature, UnsupportedAlgorithm, ValueError, TypeError) as exc:
        raise ApplePassError('apple_certificate_issuer_mismatch') from exc
    return certificate, key, intermediate


def _sign(manifest, certificate, key, intermediate):
    from cryptography.hazmat.primitives import hashes
    from cryptography.hazmat.primitives.serialization import Encoding, pkcs7
    return (pkcs7.PKCS7SignatureBuilder().set_data(manifest)
            .add_signer(certificate, key, hashes.SHA256()).add_certificate(intermediate)
            .sign(Encoding.DER, [pkcs7.PKCS7Options.DetachedSignature, pkcs7.PKCS7Options.Binary]))


def build(settings, serial, code):
    """Signed .pkpass bytes for one card."""
    if gates(settings):
        raise ApplePassError('apple_pass_unavailable')
    if not re.fullmatch(r'[0-9a-f]{32}', serial or '') or not re.fullmatch(r'[A-Z0-9]{8,64}', code or ''):
        raise ApplePassError('invalid_card')
    certificate, key, intermediate = _credentials(settings)
    card = {
        'formatVersion': 1,
        'passTypeIdentifier': settings.loyalty_apple_pass_type_id,
        'teamIdentifier': settings.loyalty_apple_team_id,
        'serialNumber': serial,
        'organizationName': ORGANISATION,
        'description': 'Degen Rewards card',
        'logoText': 'Degen Rewards',
        'backgroundColor': 'rgb(58, 13, 18)',
        'foregroundColor': 'rgb(244, 244, 244)',
        'labelColor': 'rgb(207, 207, 207)',
        'storeCard': {
            'secondaryFields': [{'key': 'membership', 'label': 'MEMBER CARD',
                                 'value': 'Scan at checkout'}],
            'backFields': [{'key': 'about', 'label': 'How it works',
                            'value': 'Show this card at the register to be added to the sale.'}],
        },
        'barcodes': [{'format': 'PKBarcodeFormatQR', 'message': code, 'messageEncoding': 'iso-8859-1'}],
    }
    files = {'pass.json': json.dumps(card, separators=(',', ':')).encode()}
    files.update({name: (ARTWORK / name).read_bytes() for name in IMAGE_NAMES})
    manifest = json.dumps({name: hashlib.sha1(data).hexdigest() for name, data in files.items()},
                          separators=(',', ':')).encode()
    files['manifest.json'] = manifest
    files['signature'] = _sign(manifest, certificate, key, intermediate)
    output = io.BytesIO()
    with zipfile.ZipFile(output, 'w', zipfile.ZIP_DEFLATED) as archive:
        for name, data in files.items():
            archive.writestr(name, data)
    return output.getvalue()
