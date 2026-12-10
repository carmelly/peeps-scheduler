import datetime
import logging
from dataclasses import dataclass
from enum import Enum
import peeps_scheduler.constants as constants
from peeps_scheduler.constants import DATE_FORMAT, DATESTR_FORMAT


class Role(Enum):
    LEADER = "leader"
    FOLLOWER = "follower"

    def opposite(self):
        return Role.FOLLOWER if self == Role.LEADER else Role.LEADER


class SwitchPreference(Enum):
    PRIMARY_ONLY = 1  # "I only want to be scheduled in my primary role"
    SWITCH_IF_PRIMARY_FULL = 2  # "Happy to dance secondary if primary is full"
    SWITCH_IF_NEEDED = 3  # "Only if needed to fill a session"


class SessionType(Enum):
    SPOTLIGHT = "spotlight"
    DEEP_DIVE = "deep_dive"


class Peep:
    def __init__(self, **kwargs):
        self.id = kwargs.get("id")
        self.full_name = kwargs.get("full_name", "")
        self.display_name = kwargs.get("display_name", "")
        self.email = kwargs.get("email", "")
        self.role = kwargs.get("role")
        self.switch_pref = kwargs.get("switch_pref") or SwitchPreference.PRIMARY_ONLY

        self.index = kwargs.get("index", 0)
        self.priority = kwargs.get("priority", 0)
        self.original_priority = self.priority
        self.total_attended = kwargs.get("total_attended", 0)
        self.availability = kwargs.get("availability", [])
        self.event_limit = kwargs.get("event_limit", 0)
        self.num_events = 0  # always start at 0, gets incremented during the run
        self.min_interval_days = kwargs.get("min_interval_days", 0)
        self.assigned_event_dates = []
        self.topic_votes = kwargs.get("topic_votes") or []
        # keep these as strings, just to print back to updated members csv
        self.active = kwargs.get("active")
        self.date_joined = kwargs.get("date_joined")
        self.responded = kwargs.get("responded", False)
        self.responded_at = kwargs.get("responded_at")  # None for a member without a response

    def to_csv(self) -> dict:
        return {
            "id": self.id,
            "Name": self.full_name,
            "Display Name": self.display_name,
            "Email Address": self.email,
            "Role": self.role.value,
            "Index": self.index,
            "Priority": self.priority,
            "Total Attended": self.total_attended,
            "Active": str(self.active).upper(),
            "Date Joined": self.date_joined,
        }

    @property
    def name(self):
        return self.display_name

    def can_attend(self, event):
        """Checks if a peep can attend an event based on peep availability, event limit, and interval.
        Does not take into account role limit, so that we can add this peep as an alternate if needed"""
        # meets the person's availability
        if event not in self.availability:
            return False

        # personal limit for the month
        if self.num_events >= self.event_limit:
            return False

        for assigned_date in self.assigned_event_dates:
            # Calculate days difference based on calendar days
            days_gap = abs((event.date.date() - assigned_date.date()).days)
            if days_gap < self.min_interval_days:
                return False

        return True

    @staticmethod
    def update_event_attendees(peeps, event):
        """For all successful attendees, reset priority and send to the back of the line."""
        for peep in event.attendees:
            peep.num_events += 1
            peep.priority = 0  # Reset priority after successful attendance
            peep.assigned_event_dates.append(event.date)

            # Move successful peeps to the end of the list
            peeps.remove(peep)
            peeps.append(peep)

    @staticmethod
    def peeps_str(peeps):
        """Return a string representation of a list of Peeps."""
        result = f"Peeps[{len(peeps)}]:\n"
        result += "\n".join(f"   {peep}" for peep in peeps)
        return result

    # full representation of a Peep, can be used as a constructor
    def __repr__(self):
        return (
            f"Peep(id={self.id}, name='{self.name}', priority={self.priority}, "
            f"availability={self.availability}, event_limit={self.event_limit}, role={self.role.name}, "
            f"total_attended={self.total_attended}, "
            f"num_events={self.num_events}, index={self.index})"
        )

    # Simplified tostring for easier testing
    def __str__(self):
        role_str = "L" if self.role == Role.LEADER else "F"
        return (
            f"Peep({self.id:>3}): p: {self.priority}, limit: {self.event_limit}, "
            f"role: {role_str}, a: {self.availability}"
        )


class Event:
    def __init__(self, **kwargs):
        self._id = kwargs.get("id", 0)
        self.date = kwargs.get("date")  # TODO: validate that this is a datetime

        self.duration_minutes = kwargs.get("duration_minutes") or constants.DEFAULT_EVENT_DURATION

        self.topic = kwargs.get("topic")

        # None when the period does not say; nothing assumes a type.
        self.session_type = kwargs.get("session_type")

        # Attendee lists are role-specific and managed via internal assignment methods.
        self._leaders = []
        self._followers = []
        self._alt_leaders = []
        self._alt_followers = []
        self._attendee_order = []  # keep track of assignment order

    @property
    def id(self):
        return self._id

    @id.setter
    def id(self, _value):
        raise AttributeError("event id is immutable")

    def __eq__(self, other):
        if isinstance(other, Event):
            return self.id == other.id
        return NotImplemented

    def __hash__(self):
        return hash(self.id)

    @property
    def config(self):
        return constants.CLASS_CONFIG[self.duration_minutes]

    @property
    def min_role(self):
        return self.config["min_role"]

    @property
    def max_role(self):
        return self.config["max_role"]

    @property
    def price(self):
        return self.config["price"]

    @property
    def price_per_person(self):
        num_people = self.num_attendees()
        # Round to nearest dollar
        return round(self.price / num_people, 0) if num_people else None

    @property
    def leaders(self) -> tuple[Peep, ...]:
        return tuple(self._leaders)

    @property
    def followers(self) -> tuple[Peep, ...]:
        return tuple(self._followers)

    @property
    def alt_leaders(self) -> tuple[Peep, ...]:
        return tuple(self._alt_leaders)

    @property
    def alt_followers(self) -> tuple[Peep, ...]:
        return tuple(self._alt_followers)

    @property
    def attendees(self) -> tuple[Peep, ...]:
        return tuple(self._attendee_order)

    def clear_participants(self):
        """
        Clear all attendees and alternates from the event.
        """
        self._leaders.clear()
        self._followers.clear()
        self._alt_leaders.clear()
        self._alt_followers.clear()
        self._attendee_order.clear()

    def get_attendees(self, role: Role = None) -> list[Peep]:
        """
        Return the list of assigned attendees.
        If a role is provided, returns attendees for that role only.
        """
        if role is None:
            return self._leaders + self._followers
        return self._leaders if role == Role.LEADER else self._followers

    def get_alternates(self, role: Role = None) -> list[Peep]:
        """
        Return the list of alternates.
        If a role is provided, returns alternates for that role only.
        """
        if role is None:
            return self._alt_leaders + self._alt_followers
        return self._alt_leaders if role == Role.LEADER else self._alt_followers

    # def set_alternates_by_role(self, role: Role, peeps: list[Peep]):
    # 	if role == Role.LEADER:
    # 		self._alt_leaders = peeps
    # 	else:
    # 		self._alt_followers = peeps

    def add_attendee(self, peep: Peep, role: Role, *, enforce_cap: bool = True):
        """
        Adds peep to the appropriate role list and tracks assignment order.

        enforce_cap=False is for a recorded roster, which can exceed max_role.
        """
        if enforce_cap and self.is_full(role):
            logging.error(f"Attempted to overfill {role.value} for Event {self.id}")
            raise RuntimeError(f"Too many attendees in role {role.value} for Event {self.id}")

        if peep in self._attendee_order:
            logging.error(f"Peep {peep.id} is already assigned to Event {self.id}")
            raise RuntimeError("Cannot add attendee twice")

        if role == Role.LEADER:
            self._leaders.append(peep)
        else:
            self._followers.append(peep)
        self._attendee_order.append(peep)  # preserve assignment order

    def add_alternate(self, peep: Peep, role: Role):
        """
        Add a peep to the alternate list for the given role.
        """
        # TODO: sanity check that peep is not already an alternate on either list
        if role == Role.LEADER:
            self._alt_leaders.append(peep)
        else:
            self._alt_followers.append(peep)

    def remove_alternate(self, peep: Peep, role: Role):
        """
        Remove a peep from the alternate list for the given role.
        Raises RuntimeError if peep is not found.
        """
        alt_list = self._alt_leaders if role == Role.LEADER else self._alt_followers

        if peep not in alt_list:
            logging.error(
                f"Peep {peep.id} not in alt list for role {role.value} in Event {self.id}"
            )
            raise RuntimeError(f"Peep {peep.id} not in {role.value} alternates")

        alt_list.remove(peep)

    def num_attendees(self, role: Role = None) -> int:
        """
        Return the number of assigned attendees.
        If a role is provided, returns the count for that role only.
        """
        return len(self.get_attendees(role))

    def meets_min(self, role: Role = None) -> bool:
        """
        Check if the event meets minimum attendance requirements.
        If a role is provided, checks only that role. Otherwise, checks both roles.
        """
        if role is None:
            return all(self.meets_min(role) for role in (Role.LEADER, Role.FOLLOWER))
        return self.num_attendees(role) >= self.min_role

    def meets_absolute_min(self) -> bool:
        """
        Return True if the event meets the fixed absolute minimum number of attendees
        per role, regardless of duration or class configuration.
        """
        return (
            len(self.leaders) >= constants.ABS_MIN_ROLE
            and len(self.followers) >= constants.ABS_MIN_ROLE
        )

    def is_full(self, role: Role = None) -> bool:
        """
        Check if the event is at maximum capacity.
        If a role is provided, checks only that role. Otherwise, checks both roles.
        """
        if role is None:
            return all(self.is_full(role) for role in (Role.LEADER, Role.FOLLOWER))
        count = self.num_attendees(role)
        if count > self.max_role:
            logging.error(
                f"Too many {role.value}s in Event {self.id}: {count} > max of {self.max_role}"
            )
            raise RuntimeError(f"Too many {role.value}s assigned")
        return count == self.max_role

    def promote_alt(self, peep: Peep, role: Role):
        """
        Promote an alternate to full attendee for the specified role.
        """
        if role == Role.LEADER:
            if peep not in self._alt_leaders:
                logging.error(f"Peep {peep.id} not found in alt_leaders before promotion")
                raise RuntimeError(f"Peep {peep.id} not in alt_leaders")
            self._leaders.append(peep)
            self._alt_leaders.remove(peep)
        elif role == Role.FOLLOWER:
            if peep not in self._alt_followers:
                logging.error(f"Peep {peep.id} not found in alt_followers before promotion")
                raise RuntimeError(f"Peep {peep.id} not in alt_followers")
            self._followers.append(peep)
            self._alt_followers.remove(peep)

        self._attendee_order.append(peep)

    def demote_attendee_to_alt(self, peep: Peep, role: Role):
        """
        Demote a full attendee to the front of the alternates list.
        """
        if role == Role.LEADER:
            if peep not in self._leaders:
                logging.error(f"Peep {peep.id} not found in leaders before demotion")
                raise RuntimeError(f"Peep {peep.id} not in leaders")
            self._leaders.remove(peep)
            self._alt_leaders.insert(0, peep)
        elif role == Role.FOLLOWER:
            if peep not in self._followers:
                logging.error(f"Peep {peep.id} not found in followers before demotion")
                raise RuntimeError(f"Peep {peep.id} not in followers")
            self._followers.remove(peep)
            self._alt_followers.insert(0, peep)

        if peep not in self._attendee_order:
            logging.error(f"Peep {peep.id} not in attendee_order before demotion")
            raise RuntimeError(f"Peep {peep.id} not in attendee_order")

        self._attendee_order.remove(peep)

    def switch_attendee_role(self, peep: Peep, from_role: Role):
        """
        Move an already-seated attendee to the opposite role.

        Unlike demote/promote, the peep stays seated throughout - only their
        role changes - so _attendee_order and the alternate lists are untouched.
        """
        to_role = from_role.opposite()
        if from_role == Role.LEADER:
            self._leaders.remove(peep)
            self._followers.append(peep)
        else:
            self._followers.remove(peep)
            self._leaders.append(peep)
        logging.debug(
            f"{peep.name} switched from {from_role.name} to {to_role.name} "
            f"during rebalancing for Event {self.id} on {self.formatted_date()}"
        )

    def balance_roles(self, effective_max_role: int | None = None):
        """
        Ensures leaders and followers are balanced within an event.

        Repeatedly resolves the most-recently-seated peep in the larger role,
        either by demoting them to alternate or, if they're willing and it
        actually helps, switching them into the smaller role instead.

        A switch moves the leader/follower gap by 2 (-1 from the larger role,
        +1 to the smaller); a demotion only moves it by 1. When the gap is
        exactly 1, switching would just flip which role is ahead rather than
        close it, so we fall back to demotion in that case.

        SWITCH_IF_NEEDED is deliberately not honored here - that preference
        is for filling an otherwise-underfilled role so the session can run
        at all, not for retaining an individual peep once minimums are met.

        effective_max_role caps the destination role's headcount for a switch.
        It defaults to this event's own max_role, but callers running a
        target_max sweep must pass the trial's lower cap - otherwise a switch
        could seat someone past the ceiling that trial is supposed to test,
        corrupting the comparison against other target_max trials.
        """
        max_role_cap = effective_max_role if effective_max_role is not None else self.max_role

        while len(self._leaders) != len(self._followers):
            larger_role = (
                Role.LEADER if len(self._leaders) > len(self._followers) else Role.FOLLOWER
            )
            smaller_role = larger_role.opposite()
            larger_list = self._leaders if larger_role == Role.LEADER else self._followers

            if not larger_list:
                logging.warning(f"Unable to balance roles for event {self.id}.")
                break

            candidate = larger_list[-1]
            gap = abs(len(self._leaders) - len(self._followers))
            can_switch = (
                gap >= 2
                and candidate.switch_pref == SwitchPreference.SWITCH_IF_PRIMARY_FULL
                and self.num_attendees(smaller_role) < max_role_cap
            )

            if can_switch:
                self.switch_attendee_role(candidate, larger_role)
            else:
                self.demote_attendee_to_alt(candidate, larger_role)

        # Post-check: roles must now be balanced and meet minimums
        if len(self.leaders) != len(self.followers):
            logging.error(
                f"Role imbalance after balancing for Event {self.id}: {len(self.leaders)}L / {len(self.followers)}F"
            )
            raise RuntimeError(f"Event {self.id} still unbalanced after balance_roles()")

    def downgrade_duration(self) -> bool:
        """
        Downgrade the event duration if current attendance no longer supports it.

        Returns True if downgraded, False if no valid shorter duration is available.
        Raises RuntimeError if roles are unbalanced or the event is not underfilled.
        """
        # Roles must be balanced before attempting downgrade
        if len(self.leaders) != len(self.followers):
            logging.error(
                f"Cannot downgrade Event {self.id}: roles are unbalanced ({len(self.leaders)}L / {len(self.followers)}F)"
            )
            raise RuntimeError("Cannot downgrade unbalanced event")

        # Event must be underfilled for its current duration
        if self.meets_min():
            logging.error(f"Event {self.id} meets minimums; cannot downgrade")
            raise RuntimeError("Cannot downgrade: event is not underfilled")

        count_per_role = len(self.leaders)
        logging.debug(
            f"Attempting to downgrade Event {self.id} due to underfill ({count_per_role}/role)"
        )

        # Search for a valid downgrade option in CLASS_CONFIG
        for duration in sorted(constants.CLASS_CONFIG.keys()):
            new_config = constants.CLASS_CONFIG[duration]
            if (
                new_config["allow_downgrade"]
                and new_config["min_role"] <= count_per_role <= new_config["max_role"]
            ):
                logging.debug(
                    f"Downgrading Event {self.id} to {duration} minutes (was {self.duration_minutes})"
                )
                self.duration_minutes = duration

                # Sanity check: after downgrade, current count must meet new min_role
                if len(self.leaders) < self.min_role:
                    logging.error(
                        f"Too few attendees after balancing for Event {self.id}: {len(self.leaders)} per role, minimum required is {self.min_role}"
                    )
                    raise RuntimeError(
                        f"Event {self.id} has too few attendees after balance_roles()"
                    )

                return True

        logging.warning(
            f"No valid downgrade found for Event {self.id} with {count_per_role} per role"
        )
        return False

    def validate_alternates(self):
        """
        Validate all alternates for this event.
        Remove any peeps who are no longer eligible to attend based on constraints.
        """
        for role in (Role.LEADER, Role.FOLLOWER):
            for peep in self.get_alternates(role)[
                :
            ]:  # copy list to avoid mutation during iteration
                if not peep.can_attend(self):
                    logging.debug(
                        f"Removing ineligible alternate {peep.name} from Event {self.id} ({role.value})"
                    )
                    self.remove_alternate(peep, role)

    def to_dict(self):
        return {
            "id": self.id,
            "date": self.date.strftime(DATE_FORMAT),
            "duration_minutes": self.duration_minutes,
        }

    def to_roster_dict(self, with_alternates: bool = False) -> dict:
        """The event with its attendees, as results.json and actual_attendance.json hold it.

        With alternates, it also holds the alternates and the participant strings that
        `pretty-results` prints. Both writers of these files use this one entry.
        """

        def entry(peep: "Peep", role: Role) -> dict:
            return {"id": peep.id, "name": peep.name, "role": role.value}

        data = self.to_dict()
        data["attendees"] = [
            entry(peep, Role.LEADER if peep in self._leaders else Role.FOLLOWER)
            for peep in self.attendees
        ]
        if with_alternates:
            data["alternates"] = [entry(peep, Role.LEADER) for peep in self.alt_leaders] + [
                entry(peep, Role.FOLLOWER) for peep in self.alt_followers
            ]
            data["leaders_string"] = self.get_participants_str(Role.LEADER)
            data["followers_string"] = self.get_participants_str(Role.FOLLOWER)
        if self.topic is not None:
            data["topic"] = self.topic
        return data

    @classmethod
    def from_dict(cls, data):
        """Convert dictionary data back into an Event object."""
        data["date"] = datetime.datetime.strptime(data["date"], DATE_FORMAT)
        return cls(**data)

    def formatted_date(self):
        dt = self.date
        formatted = dt.strftime(DATESTR_FORMAT)
        # For Unix systems, remove leading zeros manually (since %#I doesn't work)
        formatted = formatted.replace(" 0", " ")
        formatted = formatted[:-2] + formatted[-2:].lower()  # Lowercase am/pm
        return formatted

    def __repr__(self):
        """Used for logging at DEBUG level - detailed format"""
        return (
            f"Event(event_id={self.id}, date={self.date}, "
            f"min_role={self.min_role}, max_role={self.max_role}, "
            f"attendees={[peep.name for peep in self.attendees]})"
        )

    def get_participants_str(self, role: Role = None) -> str:
        """
        Return a formatted string listing assigned attendees and alternates.
        Attendees are listed in alphabetical order, while alternates are listed
        in order of assignment.

        If a role is provided, returns participants for that role only.
        If no role is given, returns both leaders and followers sections.

        Peeps dancing in their non-primary role are marked with an asterisk.
        """

        def format_group(role: Role) -> str:
            attendees = sorted(self.get_attendees(role), key=lambda p: p.name)
            alternates = self.get_alternates(role)  # Preserve assignment order

            name_str = ", ".join(
                f"*{peep.name}" if peep.role != role else peep.name for peep in attendees
            )
            alt_str = ", ".join(
                f"*{peep.name}" if peep.role != role else peep.name for peep in alternates
            )

            label = "Leaders" if role == Role.LEADER else "Followers"
            base = f"{label}({len(attendees)}): {name_str}"
            return base + (f" [alt: {alt_str}]" if alt_str else "")

        if role is None:
            return format_group(Role.LEADER) + "\n" + format_group(Role.FOLLOWER)
        return format_group(role)

    def __str__(self):
        """Used for logging at INFO level - concise format"""
        return f"Event {self.id} on {self.formatted_date()}"


class EventSequence:
    def __init__(self, events: list[Event], peeps: list[Peep]):
        # Needed for evaluation
        self.events = events
        self.peeps = peeps
        self.valid_events: list[Event] = []

        # Efficiency metrics
        self.num_unique_attendees = 0
        self.total_attendees = 0
        self.system_weight = 0
        self.priority_fulfilled = 0
        self.partnerships_fulfilled = 0
        self.mutual_unique_fulfilled = 0
        self.mutual_repeat_fulfilled = 0
        self.one_sided_fulfilled = 0
        self.normalized_utilization = 0

    @property
    def unscheduled_peeps(self) -> list["Peep"]:
        """Peeps who responded and had availability but were not scheduled."""
        return sorted(
            (p for p in self.peeps if p.responded and p.availability and p.num_events == 0),
            key=lambda p: p.name,
        )

    def to_dict(self):
        return {
            "valid_events": [
                event.to_roster_dict(with_alternates=True) for event in self.valid_events
            ],
            "num_unique_attendees": self.num_unique_attendees,
            "priority_fulfilled": self.priority_fulfilled,
            "partnerships_fulfilled": self.partnerships_fulfilled,
            "mutual_unique_fulfilled": self.mutual_unique_fulfilled,
            "mutual_repeat_fulfilled": self.mutual_repeat_fulfilled,
            "one_sided_fulfilled": self.one_sided_fulfilled,
            "system_weight": self.system_weight,
            "normalized_utilization": round(self.normalized_utilization, 2),
            "unscheduled_peeps": [
                {"id": peep.id, "name": peep.name, "role": peep.role.value}
                for peep in self.unscheduled_peeps
            ],
        }

    def finalize(self):
        """Finalizes a sequence by increasing priority for unsuccessful peeps and tracking metrics."""
        utilization_sum = 0
        eligible_count = 0

        for peep in self.peeps:
            # Update peep stats
            if peep.num_events == 0:
                # increase priority if peep responded but was not scheduled this period
                if peep.responded:
                    peep.priority += 1  # Increase priority if not assigned to any event
            else:  # peep was scheduled to at least one event
                peep.total_attended += peep.num_events

            # Track sequence efficiency metrics
            self.num_unique_attendees += 1 if peep.num_events > 0 else 0
            self.priority_fulfilled += peep.original_priority if peep.num_events > 0 else 0
            self.total_attendees += peep.num_events
            self.system_weight += peep.priority

            if peep.responded and peep.availability and peep.event_limit > 0:
                availability_count = len(set(peep.availability))
                if availability_count > 0:
                    eligible_count += 1
                    effective_limit = min(peep.event_limit, availability_count)
                    utilization_sum += peep.num_events / effective_limit

        if eligible_count > 0:
            self.normalized_utilization = (utilization_sum / eligible_count) * 100

        # Sort peeps by priority descending
        self.peeps.sort(key=lambda p: p.priority, reverse=True)

        # Reassign index based on sorted order
        for i, peep in enumerate(self.peeps):
            peep.index = i

    def calculate_partnerships_fulfilled(self, partnership_requests):
        """Calculate partnership fulfillment metrics for this sequence."""
        self.partnerships_fulfilled = 0
        self.mutual_unique_fulfilled = 0
        self.mutual_repeat_fulfilled = 0
        self.one_sided_fulfilled = 0

        if not partnership_requests:
            return

        # Flatten requests into (requester_id, target_id) pairs for fast membership checks.
        requested_pairs = {
            (request.requester.id, target.id)
            for request in partnership_requests
            for target in request.target_peeps
        }
        # Mutual pairs exist when both directions were requested (A->B and B->A).
        mutual_pairs = {
            tuple(sorted(pair)) for pair in requested_pairs if (pair[1], pair[0]) in requested_pairs
        }
        # One-sided requests are pairs with no corresponding reverse request.
        one_sided_requests = {
            pair for pair in requested_pairs if (pair[1], pair[0]) not in requested_pairs
        }

        mutual_occurrences = {}
        one_sided_satisfied = set()

        # Scan each scheduled event to count fulfilled mutual pairs and satisfied one-sided requests.
        for event in self.valid_events:
            attendee_ids = {peep.id for peep in event.attendees}
            if not attendee_ids:
                continue

            if mutual_pairs:
                for pair in mutual_pairs:
                    if pair[0] in attendee_ids and pair[1] in attendee_ids:
                        mutual_occurrences[pair] = mutual_occurrences.get(pair, 0) + 1

            if one_sided_requests:
                for requester_id, partner_id in one_sided_requests:
                    if requester_id in attendee_ids and partner_id in attendee_ids:
                        one_sided_satisfied.add((requester_id, partner_id))

        self.mutual_unique_fulfilled = len(mutual_occurrences)
        # Each extra occurrence beyond the first counts as a repeat.
        repeat_fulfilled = 0
        for count in mutual_occurrences.values():
            if count > 1:
                repeat_fulfilled += count - 1
        self.mutual_repeat_fulfilled = repeat_fulfilled
        self.one_sided_fulfilled = len(one_sided_satisfied)
        self.partnerships_fulfilled = self.mutual_unique_fulfilled + self.one_sided_fulfilled

    @staticmethod
    def get_unique_sequences(sequences):
        """
        Returns a list of unique EventSequences based on their valid events.
        """
        return list({sequence: sequence for sequence in sequences}.values())

    def __key__(self):
        """
        Returns a tuple that uniquely identifies the EventSequence.

        The key is based on:
        1. Event IDs: The unique identifier of each valid event in the sequence.
        2. Leader IDs: A sorted list of leader IDs for each event.
        3. Follower IDs: A sorted list of follower IDs for each event.

        The combination of these factors ensures that two EventSequence objects are considered equal if they contain
        the same events with the same leaders and followers.

        Returns:
            tuple: A tuple of (event ID, sorted leader IDs, sorted follower IDs) for each event in the sequence.
        """

        return tuple(
            (
                event.id,
                tuple(sorted(peep.id for peep in event.leaders)),
                tuple(sorted(peep.id for peep in event.followers)),
            )
            for event in sorted(self.valid_events, key=lambda e: e.id)
        )

    def __eq__(self, other):
        """Check equality based on the event sequence key."""
        if isinstance(other, EventSequence):
            return self.__key__() == other.__key__()
        return False

    def __hash__(self):
        """Generate a hash value based on the event sequence key."""
        return hash(self.__key__())

    def __repr__(self):
        return ", ".join(str(event.id) for event in self.events)

    def __str__(self):
        sorted_events: list[Event] = sorted(self.valid_events, key=lambda e: e.id)
        result = (
            f"EventSequence: "
            f"valid events: {{ {', '.join(str(event.id) for event in sorted_events)} }}, "
            f"unique attendees {self.num_unique_attendees}/{len(self.peeps)}, "
            f"priority fulfilled {self.priority_fulfilled}, "
            f"normalized utilization {self.normalized_utilization:.2f}%, "
            f"total attendees {self.total_attendees}, "
            f"system_weight {self.system_weight}"
        )
        result += "\t"
        for event in sorted_events:
            result += f"\n\t{event.formatted_date()}, {event.duration_minutes} mins, ${event.price_per_person:.0f}/person"
            result += f"\n\t  {event.get_participants_str(Role.LEADER)}"
            result += f"\n\t  {event.get_participants_str(Role.FOLLOWER)}"

        unassigned = [p.name for p in self.unscheduled_peeps]
        result += f"\n\tUnscheduled Peeps ({len(unassigned)}): {', '.join(unassigned) if unassigned else 'None'}"

        return result


@dataclass
class CancelledMemberAvailability:
    """Member unavailable for specific events during a period."""

    peep: Peep
    events: list[Event]


@dataclass
class PartnershipRequest:
    """Request for peep to dance with specific target peeps."""

    requester: Peep
    target_peeps: list[Peep]


@dataclass(frozen=True)
class FutureTopics:
    """The vote on future deep-dive topics: the options and how many each member may pick."""

    options: list[str]
    max_votes: int
