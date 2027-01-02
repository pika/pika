"""pika.data tests."""

import datetime
import decimal
import struct
import unittest
from collections import OrderedDict
from enum import IntEnum
from typing import ClassVar

from pika import data, exceptions, frame, spec


def _nested_table(containers, kinds='F'):
    """
    Encode a table holding *containers* tables and arrays, counting itself.

    The containers inside it cycle through *kinds* ('F' table, 'A' array), innermost first. Built
    iteratively, so depths past the recursion limit can be encoded.
    """
    value = b'I\x00\x00\x00\x01'
    for index in range(containers - 1):
        if kinds[index % len(kinds)] == 'A':
            value = b'A' + struct.pack('>I', len(value)) + value
        else:
            body = b'\x01k' + value
            value = b'F' + struct.pack('>I', len(body)) + body
    body = b'\x01k' + value
    return struct.pack('>I', len(body)) + body


def _nested_python_table(containers, kinds='F'):
    """Build a dict holding *containers* dicts and lists, counting itself."""
    value = 1
    for index in range(containers - 1):
        if kinds[index % len(kinds)] == 'A':
            value = [value]
        else:
            value = {'k': value}
    return {'k': value}


def _containers(value):
    count = 0
    while isinstance(value, (dict, list)):
        count += 1
        value = value['k'] if isinstance(value, dict) else value[0]
    return count, value


class _UnexpandableExponent(int):
    """An exponent whose power of ten fails, so expanding it fails the test."""

    def __rpow__(self, base):
        raise AssertionError('the exponent was expanded')


_UNEXPANDABLE_EXPONENT = _UnexpandableExponent(10**8)


class _UnbuildableDigits(tuple):
    """Digits that fail past the first, so building the mantissa fails the test."""

    def __iter__(self):
        yield self[0]
        raise AssertionError('the mantissa was built')


class _UnexpandableDecimal(decimal.Decimal):
    """A one-valued Decimal whose as_tuple() reports the given digits and exponent."""

    def __new__(cls, digits, exponent, sign=0):
        self = super().__new__(cls, 1)
        self._tuple = decimal.DecimalTuple(sign, digits, exponent)
        return self

    def as_tuple(self):
        return self._tuple


class DataTests(unittest.TestCase):

    INTEGER_MARKERS = (
        (data.ShortShortInt, b'b', '>b', -128, 127),
        (data.ShortShortUInt, b'B', '>B', 0, 255),
        (data.ShortInt, b's', '>h', -32768, 32767),
        (data.ShortUInt, b'u', '>H', 0, 65535),
        (data.LongUInt, b'i', '>I', 0, 4294967295),
    )

    FIELD_TBL_ENCODED = (
        b'\x00\x00\x00\xff'
        b'\x05arrayA\x00\x00\x00\x0fI\x00\x00\x00\x01I'
        b'\x00\x00\x00\x02I\x00\x00\x00\x03'
        b'\x07boolvalt\x01'
        b'\x07decimalD\x02\x00\x00\x01:'
        b'\x0bdecimal_tooD\x00\x00\x00\x00d'
        b'\x07dictvalF\x00\x00\x00\x0c\x03fooS\x00\x00\x00\x03bar'
        b'\x06intvalI\x00\x00\x00\x01'
        b'\x06bigintl\x00\x00\x00\x00\x9a\x7e\xc8\x00'
        b'\x07longvall\x00\x00\x00\x00\x36\x65\x26\x55'
        b'\x07neglongl\xff\xff\xff\xff\xff\xff\xff\xff'
        b'\x04nullV'
        b'\x06strvalS\x00\x00\x00\x04Test'
        b'\x0ctimestampvalT\x00\x00\x00\x00Ec)\x92'
        b'\x07unicodeS\x00\x00\x00\x08utf8=\xe2\x9c\x93')

    FIELD_TBL_ENCODED += b'\x05bytesx\x00\x00\x00\x06foobar'
    FIELD_TBL_ENCODED += b'\x08floatvald' + struct.pack('>d', 2.5)

    FIELD_TBL_VALUE: ClassVar[OrderedDict] = OrderedDict([
        ('array', [1, 2, 3]),
        ('boolval', True),
        ('decimal', decimal.Decimal('3.14')),
        ('decimal_too', decimal.Decimal(100)),
        ('dictval', {
            'foo': 'bar'
        }),
        ('intval', 1),
        ('bigint', 2592000000),
        ('longval', data.LongLong(912598613)),
        ('neglong', data.LongLong(-1)),
        ('null', None),
        ('strval', 'Test'),
        ('timestampval',
         datetime.datetime(2006,
                           11,
                           21,
                           16,
                           30,
                           10,
                           tzinfo=datetime.timezone.utc)),
        ('unicode', 'utf8=✓'),
        ('bytes', b'foobar'),
        ('floatval', 2.5),
    ])

    def test_decode_bytes(self):
        input = (b'\x00\x00\x00\x11'
                 b'\x05bytesx\x00\x00\x00\x06foobar')
        result = data.decode_table(input, 0)
        self.assertEqual(result, ({'bytes': b'foobar'}, 21))

    # b'\x08shortints\x04\xd2'
    # ('shortint', 1234),
    def test_decode_shortint(self):
        input = (b'\x00\x00\x00\x0c'
                 b'\x08shortints\x04\xd2')
        result = data.decode_table(input, 0)
        self.assertEqual(result, ({'shortint': 1234}, 16))

    def test_encode_table(self):
        result = []
        data.encode_table(result, self.FIELD_TBL_VALUE)
        self.assertEqual(b''.join(result), self.FIELD_TBL_ENCODED)

    def test_encode_table_bytes(self):
        result = []
        byte_count = data.encode_table(result, self.FIELD_TBL_VALUE)
        self.assertEqual(byte_count, 259)

    def test_decode_table(self):
        value, _byte_count = data.decode_table(self.FIELD_TBL_ENCODED, 0)
        self.assertDictEqual(value, self.FIELD_TBL_VALUE)

    def test_decode_table_bytes(self):
        _value, byte_count = data.decode_table(self.FIELD_TBL_ENCODED, 0)
        self.assertEqual(byte_count, 259)

    # x-delay = -30000 as a signed 64-bit 'l', as RabbitMQ sends it (#1531).
    X_DELAY_TABLE = (b'\x00\x00\x00\x11'
                     b'\x07x-delayl\xff\xff\xff\xff\xff\xff\x8a\xd0')

    def test_decode_signed_long_negative(self):
        result, _ = data.decode_table(self.X_DELAY_TABLE, 0)
        self.assertEqual(result, {'x-delay': -30000})
        self.assertIs(type(result['x-delay']), data.LongLong)

    def test_negative_long_long_encodes_as_l(self):
        pieces = []
        data.encode_table(pieces, {'x-delay': data.LongLong(-30000)})
        self.assertEqual(b''.join(pieces), self.X_DELAY_TABLE)

    def test_long_long_encodes_as_l_whatever_its_magnitude(self):
        for value in (0, 5, -1, 2**31, -2**63, 2**63 - 1):
            with self.subTest(value=value):
                pieces = []
                self.assertEqual(
                    data.encode_value(pieces, data.LongLong(value)), 9)
                self.assertEqual(b''.join(pieces),
                                 b'l' + struct.pack('>q', value))

    def test_plain_int_that_fits_32_bits_encodes_as_I(self):
        for value in (5, -1, -2**31, 2**31 - 1):
            with self.subTest(value=value):
                pieces = []
                data.encode_value(pieces, value)
                self.assertEqual(b''.join(pieces),
                                 b'I' + struct.pack('>i', value))

    def test_I_decodes_as_a_signed_plain_int(self):
        value, _ = data.decode_value(b'I\xff\xff\xff\xff', 0)
        self.assertEqual(value, -1)
        self.assertIs(type(value), int)

    def test_received_l_and_L_values_are_resent_as_l(self):
        payload = struct.pack('>q', 5)
        for tag in (b'l', b'L'):
            with self.subTest(tag=tag):
                value, _ = data.decode_value(tag + payload, 0)
                self.assertIs(type(value), data.LongLong)
                pieces = []
                data.encode_value(pieces, value)
                self.assertEqual(b''.join(pieces), b'l' + payload)

    def test_long_long_outside_signed_64_bits_raises_unencodable_long_error(
            self):
        for value in (2**63, -2**63 - 1):
            with self.subTest(value=value):
                self.assertRaises(exceptions.UnencodableLongError,
                                  data.encode_value, [], data.LongLong(value))

    def test_long_long_arithmetic_returns_int(self):
        self.assertIs(type(data.LongLong(5) + 1), int)

    def test_integer_marker_boundaries_roundtrip(self):
        for marker, tag, fmt, minimum, maximum in self.INTEGER_MARKERS:
            for value in (minimum, maximum):
                with self.subTest(tag=tag, value=value):
                    encoded = tag + struct.pack(fmt, value)
                    pieces = []
                    length = data.encode_value(pieces, marker(value))
                    self.assertEqual(b''.join(pieces), encoded)
                    self.assertEqual(length, len(encoded))
                    decoded, offset = data.decode_value(encoded, 0)
                    self.assertIs(type(decoded), int)
                    self.assertEqual(decoded, value)
                    self.assertEqual(offset, len(encoded))

    def test_out_of_range_integer_marker_raises(self):
        for marker, tag, _, minimum, maximum in self.INTEGER_MARKERS:
            for value in (minimum - 1, maximum + 1):
                with self.subTest(tag=tag, value=value):
                    with self.assertRaises(
                            exceptions.UnencodableIntegerError) as raised:
                        data.encode_value([], marker(value))
                    self.assertIs(type(raised.exception),
                                  exceptions.UnencodableIntegerError)
                    self.assertIn(f'{marker.__name__}({value})',
                                  str(raised.exception))

    def test_every_out_of_range_integer_raises_unencodable_integer_error(self):
        for value in (2**63, data.LongLong(2**63), data.ShortInt(2**15)):
            with self.subTest(value=value):
                self.assertRaises(exceptions.UnencodableIntegerError,
                                  data.encode_value, [], value)

    def test_marker_subclass_keeps_the_marker_tag(self):

        class Level(data.ShortShortUInt):
            pass

        pieces = []
        data.encode_value(pieces, Level(5))
        self.assertEqual(b''.join(pieces), b'B\x05')

    def test_float_subclass_other_than_float_marker_encodes_as_double(self):

        class Double(float):
            pass

        pieces = []
        data.encode_value(pieces, Double(0.1))
        self.assertEqual(b''.join(pieces), b'd' + struct.pack('>d', 0.1))

    def test_integer_marker_arithmetic_returns_int(self):
        for marker, tag, _, _, _ in self.INTEGER_MARKERS:
            with self.subTest(tag=tag):
                self.assertIs(type(marker(5) + 1), int)

    def test_int_enum_encodes_as_plain_int(self):

        class Number(IntEnum):
            SMALL = 5
            LARGE = 2**31

        cases = (
            (Number.SMALL, b'I', '>i'),
            (Number.LARGE, b'l', '>q'),
        )
        for value, tag, fmt in cases:
            with self.subTest(value=value):
                pieces = []
                data.encode_value(pieces, value)
                self.assertEqual(b''.join(pieces),
                                 tag + struct.pack(fmt, value))

    def test_bytes_table_key_is_encoded_as_is(self):
        pieces = []
        data.encode_table(pieces, {b'k\xff': 1})
        self.assertEqual(b''.join(pieces),
                         b'\x00\x00\x00\x08\x02k\xffI\x00\x00\x00\x01')

    def test_non_string_table_key_raises_type_error_naming_it(self):
        with self.assertRaisesRegex(TypeError, 'short string.*not int'):
            data.encode_table([], {1: 'a'})

    def test_lone_surrogate_string_raises_unencodable_string_error(self):
        # A lone surrogate has no UTF-8 encoding; it must surface as an
        # AMQPError, not a bare UnicodeEncodeError, as a value or a key.
        for encode in (
                lambda: data.encode_value([], '\ud800'),
                lambda: data.encode_table([], {'k': '\ud800'}),
                lambda: data.encode_table([], {'\ud800': 1}),
                lambda: data.encode_short_string([], '\ud800'),
        ):
            with self.assertRaises(exceptions.UnencodableStringError) as raised:
                encode()
            self.assertIsInstance(raised.exception, exceptions.AMQPError)
            # The error text itself must be encodable, so logging it is safe.
            str(raised.exception).encode('utf-8')

    def test_received_timestamp_at_or_above_2_to_63_cannot_be_resent(self):
        # Such a 'T' decodes to a plain int (see decode_value); resending it
        # raises the documented UnencodableLongError, since no field-table
        # integer type holds it.
        value, _ = data.decode_value(b'T' + struct.pack('>Q', 2**63), 0)
        self.assertEqual(value, 2**63)
        self.assertRaises(exceptions.UnencodableLongError, data.encode_value,
                          [], value)

    def test_encode_raises(self):
        self.assertRaises(exceptions.UnsupportedAMQPFieldException,
                          data.encode_table, [], {'foo': {1, 2, 3}})

    def test_encode_long_long_boundaries_roundtrip(self):
        """The widest integers that still fit a long-long round-trip."""
        for value in (2**63 - 1, -2**63):
            pieces = []
            data.encode_value(pieces, value)
            decoded, offset = data.decode_value(b''.join(pieces), 0)
            self.assertEqual(decoded, value)
            self.assertEqual(offset, 9)

    def test_encode_long_out_of_range(self):
        # An int wider than signed 64-bit has no AMQP field-table integer
        # type, so it is rejected instead of raising a raw struct.error.
        self.assertRaises(exceptions.UnencodableLongError, data.encode_value,
                          [], 2**63)
        self.assertRaises(exceptions.UnencodableLongError, data.encode_value,
                          [], -2**63 - 1)

    def test_encode_timestamp_epoch_roundtrip(self):
        value = datetime.datetime(1970, 1, 1, tzinfo=datetime.timezone.utc)
        pieces = []
        data.encode_value(pieces, value)
        decoded, offset = data.decode_value(b''.join(pieces), 0)
        self.assertEqual(decoded, value)
        self.assertEqual(offset, 9)

    def test_encode_timestamp_before_epoch(self):
        # 'T' is an unsigned 64-bit POSIX time, so a pre-1970 datetime has no
        # representation and is rejected instead of raising a struct.error.
        value = datetime.datetime(1969, 12, 31, tzinfo=datetime.timezone.utc)
        self.assertRaises(exceptions.UnencodableTimestampError,
                          data.encode_value, [], value)

    def test_encode_timestamp_min_year_aware_before_epoch(self):
        # Converting this to UTC crosses MINYEAR; it is pre-epoch and must
        # raise UnencodableTimestampError, not a bare OverflowError.
        value = datetime.datetime.min.replace(
            tzinfo=datetime.timezone(datetime.timedelta(hours=1)))
        self.assertRaises(exceptions.UnencodableTimestampError,
                          data.encode_value, [], value)

    def test_encode_timestamp_max_year_aware(self):
        # UTC is 10000-01-01T00:59:59, which fits the u64 field; converting
        # through utctimetuple() overflowed past MAXYEAR.
        value = datetime.datetime.max.replace(
            tzinfo=datetime.timezone(datetime.timedelta(hours=-1)))
        pieces = []
        data.encode_value(pieces, value)
        # 10000-01-01T00:59:59 UTC in POSIX seconds; decoding it back would
        # overflow datetime, so assert on the packed field.
        self.assertEqual(b''.join(pieces),
                         b'T' + (253402304399).to_bytes(8, 'big'))

    def test_encode_timestamp_without_a_utc_offset_treated_as_utc(self):

        class NoOffset(datetime.tzinfo):

            def utcoffset(self, dt):
                return None

        pieces = []
        data.encode_value(
            pieces, datetime.datetime(1970, 1, 1, 0, 0, 1, tzinfo=NoOffset()))
        self.assertEqual(b''.join(pieces), b'T' + (1).to_bytes(8, 'big'))

    def test_encode_timestamp_ignores_a_subclass_subtraction(self):

        class Shifted(datetime.datetime):

            def __sub__(self, other):
                return datetime.timedelta(days=1)

        pieces = []
        data.encode_value(pieces, Shifted(1970, 1, 1, 0, 0, 1))
        self.assertEqual(b''.join(pieces), b'T' + (1).to_bytes(8, 'big'))

    def test_encode_timestamp_uses_one_utc_offset_lookup(self):

        class Fickle(datetime.tzinfo):
            calls = 0

            def utcoffset(self, dt):
                Fickle.calls += 1
                if Fickle.calls % 2:
                    return None
                return datetime.timedelta(0)

        class Overriding(datetime.datetime):

            def utcoffset(self):
                return datetime.timedelta(hours=1)

        for value in (datetime.datetime(1970, 1, 1, 0, 0, 1, tzinfo=Fickle()),
                      Overriding(1970, 1, 1, 0, 0, 1)):
            with self.subTest(value=value):
                pieces = []
                data.encode_value(pieces, value)
                self.assertEqual(b''.join(pieces),
                                 b'T' + (1).to_bytes(8, 'big'))

    def test_encode_timestamp_naive_treated_as_utc(self):
        pieces = []
        data.encode_value(pieces, datetime.datetime(1970, 1, 1, 0, 0, 1))
        decoded, _ = data.decode_value(b''.join(pieces), 0)
        self.assertEqual(
            decoded,
            datetime.datetime(1970, 1, 1, 0, 0, 1,
                              tzinfo=datetime.timezone.utc))

    def test_decode_raises(self):
        self.assertRaises(exceptions.InvalidFieldTypeException,
                          data.decode_table,
                          b'\x00\x00\x00\t\x03fooZ\x00\x00\x04\xd2', 0)

    def test_long_repr(self):
        value = 912598613
        self.assertEqual(repr(value), '912598613')

    def test_encode_short_string_too_long(self):
        self.assertRaises(exceptions.ShortStringTooLong,
                          data.encode_short_string, [], 'a' * 256)

    def test_decode_short_string_invalid_utf8(self):
        encoded = b'\x02\xff\xfe'
        value, offset = data.decode_short_string(encoded, 0)
        self.assertIsInstance(value, bytes)
        self.assertEqual(value, b'\xff\xfe')
        self.assertEqual(offset, 3)

    def test_encode_decimal_scale_too_large(self):
        value = decimal.Decimal('0.' + '0' * 300 + '1')
        self.assertRaises(exceptions.UnencodableDecimalError, data.encode_value,
                          [], value)

    def test_encode_decimal_keeps_the_scale_it_carries(self):
        value = decimal.Decimal('1.0000000000')
        self.assertRaises(exceptions.UnencodableDecimalError, data.encode_value,
                          [], value)
        pieces = []
        data.encode_value(pieces, value.normalize())
        self.assertEqual(b''.join(pieces), b'D\x00\x00\x00\x00\x01')

    def test_encode_decimal_mantissa_out_of_range(self):
        value = decimal.Decimal('99999999999999999999.99')
        self.assertRaises(exceptions.UnencodableDecimalError, data.encode_value,
                          [], value)

    def test_encode_decimal_huge_exponent_is_rejected_without_expanding_it(
            self):
        for sign, digits in ((0, (1,)), (1, (9, 9))):
            with self.subTest(sign=sign, digits=digits):
                value = _UnexpandableDecimal(digits, _UNEXPANDABLE_EXPONENT,
                                             sign)
                self.assertRaises(exceptions.UnencodableDecimalError,
                                  data.encode_value, [], value)

    def test_encode_decimal_long_mantissa_is_rejected_before_it_is_built(self):
        value = _UnexpandableDecimal(_UnbuildableDigits((1,) * 11), -5)
        self.assertRaises(exceptions.UnencodableDecimalError, data.encode_value,
                          [], value)

    def test_encode_decimal_zero_with_huge_exponent_encodes_zero(self):
        pieces = []
        value = _UnexpandableDecimal((0,), _UNEXPANDABLE_EXPONENT)
        self.assertEqual(data.encode_value(pieces, value), 6)
        self.assertEqual(b''.join(pieces), b'D\x00\x00\x00\x00\x00')

    def test_encode_decimal_at_the_signed_32_bit_bounds(self):
        for value, decimals, raw in (('-2147483648', 0, -2**31), ('2147483647',
                                                                  0, 2**31 - 1),
                                     ('-2147483.648', 3, -2**31)):
            with self.subTest(value=value):
                pieces = []
                data.encode_value(pieces, decimal.Decimal(value))
                self.assertEqual(b''.join(pieces),
                                 struct.pack('>cBi', b'D', decimals, raw))
        for value in ('2147483648', '-2147483649'):
            with self.subTest(value=value):
                self.assertRaises(exceptions.UnencodableDecimalError,
                                  data.encode_value, [], decimal.Decimal(value))

    def test_encode_decimal_largest_positive_exponent(self):
        pieces = []
        data.encode_value(pieces, decimal.Decimal('2E+9'))
        self.assertEqual(b''.join(pieces),
                         struct.pack('>cBi', b'D', 0, 2 * 10**9))
        self.assertRaises(exceptions.UnencodableDecimalError, data.encode_value,
                          [], decimal.Decimal('3E+9'))
        self.assertRaises(exceptions.UnencodableDecimalError, data.encode_value,
                          [], decimal.Decimal('1E+10'))

    def test_encode_decimal_nan(self):
        self.assertRaises(exceptions.UnencodableDecimalError, data.encode_value,
                          [], decimal.Decimal('NaN'))

    def test_encode_decimal_infinity(self):
        self.assertRaises(exceptions.UnencodableDecimalError, data.encode_value,
                          [], decimal.Decimal('Infinity'))

    def test_encode_decimal_excess_precision_is_not_silently_rounded(self):
        # A finite value with more significant digits than the thread-local
        # decimal context precision (28 by default) must be rejected, not
        # silently rounded down to a small mantissa and encoded as a different
        # number. as_tuple() keeps every digit regardless of context.
        value = decimal.Decimal('1.0000000000000000000000000000005')
        self.assertRaises(exceptions.UnencodableDecimalError, data.encode_value,
                          [], value)

    def test_encode_decimal_context_precision_does_not_affect_result(self):
        # Encoding must not depend on the ambient decimal context, so a low
        # context precision cannot round an in-range value before it is packed.
        value = decimal.Decimal('12345.6789')
        with decimal.localcontext() as ctx:
            ctx.prec = 3
            pieces = []
            data.encode_table(pieces, {'k': value})
        decoded, _ = data.decode_table(b''.join(pieces), 0)
        self.assertEqual(decoded, {'k': value})

    def test_decode_decimal_ignores_context_precision(self):
        for raw, scale in ((123456789, 4), (-123456789, 4), (2147483647, 0),
                           (-2147483648, 255), (110, 2), (0, 255)):
            with self.subTest(raw=raw, scale=scale):
                encoded = struct.pack('>cBi', b'D', scale, raw)
                expected = decimal.Decimal(f'{raw}e-{scale}')
                with decimal.localcontext() as ctx:
                    ctx.prec = 3
                    decoded, offset = data.decode_value(encoded, 0)
                self.assertEqual(decoded.as_tuple(), expected.as_tuple())
                self.assertEqual(offset, len(encoded))

    def test_decode_decimal_ignores_context_traps(self):
        value = decimal.Decimal('12345.6789')
        pieces = []
        data.encode_table(pieces, {'nested': {'decimal': value}})
        encoded = b''.join(pieces)
        with decimal.localcontext() as ctx:
            ctx.prec = 3
            ctx.Emin = -2
            ctx.Emax = 2
            for signal in ctx.traps:
                ctx.traps[signal] = True
            ctx.clear_flags()
            decoded, offset = data.decode_table(encoded, 0)
            self.assertFalse(any(ctx.flags.values()))
        self.assertEqual(decoded, {'nested': {'decimal': value}})
        self.assertEqual(offset, len(encoded))

    def test_encode_decimal_preserves_trailing_zeros(self):
        # Dropping normalize() keeps the scale exactly as given, so a value
        # with trailing fractional zeros round-trips to that same scale.
        value = decimal.Decimal('1.10')
        pieces = []
        data.encode_table(pieces, {'k': value})
        decoded, _ = data.decode_table(b''.join(pieces), 0)
        self.assertEqual(decoded, {'k': value})

    def test_decode_value_short_short_int(self):
        # b'b' = signed byte
        encoded = b'\x00\x00\x00\x04\x01kb\xff'
        result, _ = data.decode_table(encoded, 0)
        self.assertEqual(result, {'k': -1})

    def test_decode_value_short_short_uint(self):
        # b'B' = unsigned byte
        encoded = b'\x00\x00\x00\x04\x01kB\xff'
        result, _ = data.decode_table(encoded, 0)
        self.assertEqual(result, {'k': 255})

    def test_decode_value_short_int(self):
        # b'U' = signed short
        encoded = b'\x00\x00\x00\x05\x01kU' + struct.pack('>h', -1000)
        result, _ = data.decode_table(encoded, 0)
        self.assertEqual(result, {'k': -1000})
        self.assertIs(type(result['k']), int)

    def test_decode_value_short_uint(self):
        # b'u' = unsigned short
        encoded = b'\x00\x00\x00\x05\x01ku' + struct.pack('>H', 1000)
        result, _ = data.decode_table(encoded, 0)
        self.assertEqual(result, {'k': 1000})

    def test_decode_value_long_uint(self):
        # b'i' = unsigned long
        encoded = b'\x00\x00\x00\x07\x01ki' + struct.pack('>I', 4294967295)
        result, _ = data.decode_table(encoded, 0)
        self.assertEqual(result, {'k': 4294967295})

    def test_decode_value_long_long_int_uppercase(self):
        # b'L' = signed 64-bit int
        encoded = b'\x00\x00\x00\x0b\x01kL' + struct.pack('>q', -30000)
        result, _ = data.decode_table(encoded, 0)
        self.assertEqual(result, {'k': -30000})
        self.assertIs(type(result['k']), data.LongLong)

    def test_decode_value_float(self):
        # b'f' = 32-bit float
        encoded = b'\x00\x00\x00\x07\x01kf' + struct.pack('>f', 1.5)
        result, _ = data.decode_table(encoded, 0)
        self.assertAlmostEqual(result['k'], 1.5, places=5)
        self.assertIs(type(result['k']), float)

    def test_decode_value_double(self):
        # b'd' = 64-bit double
        encoded = b'\x00\x00\x00\x0b\x01kd' + struct.pack('>d', 3.14)
        result, _ = data.decode_table(encoded, 0)
        self.assertAlmostEqual(result['k'], 3.14, places=10)
        self.assertIs(type(result['k']), float)

    def test_encode_value_double(self):
        # A Python float is a C double, so it encodes as b'd'
        pieces = []
        length = data.encode_value(pieces, 3.14)
        self.assertEqual(b''.join(pieces), b'd' + struct.pack('>d', 3.14))
        self.assertEqual(length, 9)

    def test_encode_decode_float_roundtrip(self):
        for value in (0.0, -0.0, 3.14, -1.5, 1e300, -1e300, 5e-324):
            table = {'k': value}
            pieces = []
            data.encode_table(pieces, table)
            decoded, _ = data.decode_table(b''.join(pieces), 0)
            self.assertEqual(decoded, table)

    def test_encode_non_finite_float_raises(self):
        for value in (float('inf'), float('-inf'), float('nan')):
            with self.subTest(value=value):
                self.assertRaises(exceptions.UnencodableFloatError,
                                  data.encode_value, [], value)

    def test_encode_table_with_non_finite_float_raises(self):
        table = {'nested': [{'k': float('nan')}]}
        self.assertRaises(exceptions.UnencodableFloatError, data.encode_table,
                          [], table)

    def test_reencode_wire_float(self):
        # A 32-bit b'f' field off the wire must survive a decode/encode cycle,
        # which is what forwarding a message with its headers does
        encoded = b'\x00\x00\x00\x07\x01kf' + struct.pack('>f', 1.5)
        decoded, _ = data.decode_table(encoded, 0)
        pieces = []
        data.encode_table(pieces, decoded)
        redecoded, _ = data.decode_table(b''.join(pieces), 0)
        self.assertEqual(redecoded, decoded)

    def test_float_marker_roundtrip(self):
        maximum = float.fromhex('0x1.fffffep+127')
        for value in (1.5, -0.0, -maximum, maximum):
            with self.subTest(value=value):
                pieces = []
                length = data.encode_value(pieces, data.Float(value))
                encoded = b'f' + struct.pack('>f', value)
                self.assertEqual(b''.join(pieces), encoded)
                self.assertEqual(length, len(encoded))
                decoded, offset = data.decode_value(encoded, 0)
                self.assertIs(type(decoded), float)
                self.assertEqual(decoded, value)
                self.assertEqual(struct.pack('>f', decoded), encoded[1:])
                self.assertEqual(offset, length)

    def test_float_marker_just_above_the_single_maximum_encodes_as_it(self):
        maximum = b'f' + struct.pack('>f', float.fromhex('0x1.fffffep+127'))
        # 3.4028235e38 is how Java and .NET print the maximum single.
        for value in (3.4028235e38, float.fromhex('0x1.fffffefffffffp+127')):
            with self.subTest(value=value):
                pieces = []
                data.encode_value(pieces, data.Float(value))
                self.assertEqual(b''.join(pieces), maximum)

    def test_encode_non_finite_float_marker_raises(self):
        for value in (float('inf'), float('-inf'), float('nan')):
            with self.subTest(value=value):
                self.assertRaises(exceptions.UnencodableFloatError,
                                  data.encode_value, [], data.Float(value))

    def test_encode_out_of_range_float_marker_raises(self):
        halfway = float.fromhex('0x1.ffffffp+127')
        for value in (halfway, -halfway, 1e300, -1e300):
            with self.subTest(value=value):
                self.assertRaises(exceptions.UnencodableFloatError,
                                  data.encode_value, [], data.Float(value))

    def test_float_marker_arithmetic_returns_float(self):
        self.assertIs(type(data.Float(1.5) + 1), float)

    def test_decode_value_long_string_invalid_utf8(self):
        # b'S' with non-UTF-8 content stays as bytes
        raw = b'\xff\xfe'
        encoded = b'\x00\x00\x00\x09\x01kS' + struct.pack('>I', len(raw)) + raw
        result, _ = data.decode_table(encoded, 0)
        self.assertIsInstance(result['k'], bytes)
        self.assertEqual(result['k'], raw)

    def test_decode_value_timestamp_max_representable(self):
        encoded = b'\x00\x00\x00\x0b\x01kT' + struct.pack('>Q', 253402300799)
        result, _ = data.decode_table(encoded, 0)
        self.assertEqual(
            result['k'],
            datetime.datetime(9999,
                              12,
                              31,
                              23,
                              59,
                              59,
                              tzinfo=datetime.timezone.utc))

    def test_decode_value_timestamp_out_of_datetime_range(self):
        # `timestamp` is a u64 (AMQP 0-9-1 errata), so the wire carries values
        # `datetime` cannot hold; they must not raise out of the decoder.
        values = (253402300800, 1772000000000, 2**63 - 1, 2**64 - 1)
        decoded = {}
        for seconds in values:
            encoded = (b'\x00\x00\x00\x0b\x01kT' + struct.pack('>Q', seconds))
            result, offset = data.decode_table(encoded, 0)
            self.assertEqual(offset, 15)
            decoded[seconds] = result['k']
        self.assertEqual(decoded, {seconds: seconds for seconds in values})

    def test_decode_table_rejects_a_value_past_the_declared_length(self):
        # The entry starts inside the declared 1-byte table but ends past it;
        # decoding it would read bytes that belong to whatever follows (#1939).
        encoded = b'\x00\x00\x00\x01\x08shortints\x04\xd2'
        with self.assertRaisesRegex(exceptions.InvalidFrameError,
                                    'past the declared table length'):
            data.decode_table(encoded, 0)

    def test_decode_array_rejects_a_value_past_the_declared_length(self):
        with self.assertRaisesRegex(exceptions.InvalidFrameError,
                                    'past the declared array length'):
            data.decode_value(b'A\x00\x00\x00\x01s\x04\xd2', 0)

    def test_decode_table_rejects_a_nested_table_past_its_length(self):
        # The outer table is sized for the inner entry as written, so only
        # the inner table's declared length is overrun.
        inner = b'F\x00\x00\x00\x01\x08shortints\x04\xd2'
        body = b'\x01k' + inner
        encoded = struct.pack('>I', len(body)) + body
        with self.assertRaisesRegex(exceptions.InvalidFrameError,
                                    'past the declared table length'):
            data.decode_table(encoded, 0)

    def test_decode_table_decodes_nesting_at_the_limit(self):
        for kinds in ('F', 'A', 'FA', 'AF'):
            with self.subTest(kinds=kinds):
                encoded = _nested_table(33, kinds)
                value, offset = data.decode_table(encoded, 0)
                self.assertEqual(offset, len(encoded))
                self.assertEqual(_containers(value), (33, 1))

    def test_decode_table_rejects_nesting_past_the_limit(self):
        for kinds in ('F', 'A', 'FA', 'AF'):
            for containers in (34, 2000):
                with self.subTest(
                        kinds=kinds,
                        containers=containers), self.assertRaisesRegex(
                            exceptions.InvalidFrameError, 'more than 32 deep'):
                    data.decode_table(_nested_table(containers, kinds), 0)

    def test_decode_table_rejects_an_empty_container_past_the_limit(self):
        for empty in (b'A\x00\x00\x00\x00', b'F\x00\x00\x00\x00'):
            value = empty
            for _ in range(32):
                body = b'\x01k' + value
                value = b'F' + struct.pack('>I', len(body)) + body
            body = b'\x01k' + value
            with self.subTest(empty=empty[:1]), self.assertRaisesRegex(
                    exceptions.InvalidFrameError, 'more than 32 deep'):
                data.decode_table(struct.pack('>I', len(body)) + body, 0)

    def test_decode_value_counts_a_top_level_container(self):
        for containers, decodes in ((32, True), (33, False)):
            inner = _nested_table(containers)
            encoded = b'A' + struct.pack('>I', len(inner) + 1) + b'F' + inner
            with self.subTest(containers=containers + 1):
                if decodes:
                    value, _ = data.decode_value(encoded, 0)
                    self.assertEqual(_containers(value), (33, 1))
                else:
                    with self.assertRaises(exceptions.InvalidFrameError):
                        data.decode_value(encoded, 0)

    @staticmethod
    def _frame(frame_type, channel, payload):
        return (struct.pack('>BHI', frame_type, channel, len(payload)) +
                payload + b'\xce')

    def _header_frame(self, headers, body_size=0):
        payload = (struct.pack('>HHQH', spec.Basic.INDEX, 0, body_size,
                               spec.BasicProperties.FLAG_HEADERS) + headers)
        return self._frame(spec.FRAME_HEADER, 1, payload)

    def _start_frame(self, server_properties):
        payload = (struct.pack('>IBB', spec.Connection.Start.INDEX, 0, 9) +
                   server_properties + struct.pack('>I', 5) + b'PLAIN' +
                   struct.pack('>I', 5) + b'en_US')
        return self._frame(spec.FRAME_METHOD, 0, payload)

    def test_decode_frame_rejects_deep_server_properties(self):
        for kinds in ('F', 'FA'):
            with self.subTest(kinds=kinds):
                _, decoded = frame.decode_frame(
                    self._start_frame(_nested_table(33, kinds)), 0)
                self.assertIsInstance(decoded.method, spec.Connection.Start)
                for containers in (34, 2000):
                    with self.assertRaisesRegex(exceptions.InvalidFrameError,
                                                'more than 32 deep'):
                        frame.decode_frame(
                            self._start_frame(_nested_table(containers, kinds)),
                            0)

    def test_decode_frame_marks_deep_headers_and_keeps_body_size(self):
        for kinds in ('F', 'FA'):
            with self.subTest(kinds=kinds):
                encoded = self._header_frame(_nested_table(33, kinds))
                consumed, decoded = frame.decode_frame(encoded, 0)
                self.assertEqual(consumed, len(encoded))
                self.assertIsNone(decoded.decode_error)
                self.assertEqual(_containers(decoded.properties.headers),
                                 (33, 1))
                for containers in (34, 2000):
                    encoded = self._header_frame(_nested_table(
                        containers, kinds),
                                                 body_size=7)
                    consumed, decoded = frame.decode_frame(encoded, 0)
                    self.assertEqual(consumed, len(encoded))
                    self.assertIsInstance(decoded, frame.Header)
                    self.assertEqual(decoded.body_size, 7)
                    self.assertRegex(str(decoded.decode_error),
                                     'more than 32 deep')
                    self.assertIsInstance(decoded.decode_error,
                                          exceptions.InvalidFrameError)

    def test_encode_table_encodes_nesting_at_the_limit(self):
        for kinds in ('F', 'A', 'FA', 'AF'):
            with self.subTest(kinds=kinds):
                table = _nested_python_table(33, kinds)
                pieces = []
                data.encode_table(pieces, table)
                decoded, _ = data.decode_table(b''.join(pieces), 0)
                self.assertEqual(decoded, table)

    def test_encode_table_rejects_nesting_past_the_limit(self):
        for kinds in ('F', 'A', 'FA', 'AF'):
            for containers in (34, 2000):
                with self.subTest(
                        kinds=kinds,
                        containers=containers), self.assertRaisesRegex(
                            ValueError, 'more than 32 deep'):
                    data.encode_table([],
                                      _nested_python_table(containers, kinds))

    def test_encode_value_counts_a_top_level_container(self):
        for containers, encodes in ((32, True), (33, False)):
            value = [_nested_python_table(containers)]
            with self.subTest(containers=containers + 1):
                if encodes:
                    pieces = []
                    data.encode_value(pieces, value)
                    decoded, _ = data.decode_value(b''.join(pieces), 0)
                    self.assertEqual(decoded, value)
                else:
                    with self.assertRaisesRegex(ValueError,
                                                'more than 32 deep'):
                        data.encode_value([], value)

    def test_encode_rejects_cyclic_containers(self):
        cyclic_dict = {}
        cyclic_dict['self'] = cyclic_dict
        cyclic_list = []
        cyclic_list.append(cyclic_list)
        for value in ({'a': cyclic_dict}, {'a': cyclic_list}):
            name = type(value['a']).__name__
            with self.subTest(value=name), self.assertRaisesRegex(
                    ValueError, 'more than 32 deep'):
                data.encode_table([], value)
