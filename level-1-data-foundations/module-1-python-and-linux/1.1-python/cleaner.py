
import argparse
import csv
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parent


class Register:
    def __init__(self):
        self.members = {}
        self.rejects = []

    def add(self, row):
        if len(row) != 3:
            raise ValueError('Expected 3 fields')

        code, alias, units = (value.strip() for value in row)

        if not code or not alias:
            raise ValueError('Missing ID or alias')

        if not units.isascii() or not units.isdecimal() or int(units) <= 0:
            raise ValueError('Units must be a positive whole number')

        if code in self.members:
            raise ValueError(f'Duplicate ID: {code}')

        self.members[code] = {
            'id': code,
            'alias': alias,
            'units': int(units)
        }

    def read(self, source):
        with source.open(encoding='utf-8-sig', newline='') as handle:
            rows = csv.reader(handle, strict=True)

            if next(rows, None) != ['id', 'alias', 'units']:
                raise ValueError('Expected header: id,alias,units')

            for row in rows:

                # Extract customer ID from the CSV row
                customer_id = row[0].strip() if row else ''

                # Handle missing or empty customer IDs
                customer_id = customer_id or 'UNKNOWN'

                try:
                    self.add(row)

                except ValueError as error:

                    # Capture customer ID and rejection reason
                    self.rejects.append(
                        f'Line {rows.line_num} | '
                        f'Customer ID: {customer_id} | '
                        f'Reason: {error}'
                    )

    def save(self, folder):
        folder.mkdir(parents=True, exist_ok=True)

        records = list(self.members.values())

        target = folder / 'members.json'
        temp = target.with_suffix('.tmp')

        temp.write_text(
            json.dumps(records, indent=4),
            encoding='utf-8'
        )

        if json.loads(temp.read_text(encoding='utf-8')) != records:
            raise ValueError('Saved data did not match')

        # Generate rejection log
        (folder / 'rejected.log').write_text(
            '\n'.join(self.rejects),
            encoding='utf-8'
        )

        temp.replace(target)


def main():
    parser = argparse.ArgumentParser(
        description='CSV Data Cleanser'
    )

    parser.add_argument(
        'source',
        type=Path,
        nargs='?',
        default=ROOT / 'members.csv'
    )

    args = parser.parse_args()

    register = Register()

    folder = ROOT / 'output' / args.source.stem

    try:
        if not args.source.is_file():
            raise FileNotFoundError(
                f'Input file not found: {args.source}'
            )

        if args.source.suffix.lower() != '.csv':
            raise ValueError('Input file must be a CSV file')

        register.read(args.source)
        register.save(folder)

    except (OSError, ValueError, csv.Error) as error:
        print(f'File error: {error}')
        return 1

    kept = len(register.members)
    rejected = len(register.rejects)

    print(f'Total records: {kept + rejected}')
    print(f'Valid records: {kept}')
    print(f'Rejected records: {rejected}')
    print('Kept IDs:', ', '.join(register.members) or '(none)')
    print('Output folder:', folder)

    return 0


if __name__ == '__main__':
    raise SystemExit(main())
