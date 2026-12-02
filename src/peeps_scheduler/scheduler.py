import copy
import logging
import time
import peeps_scheduler.constants as constants
from peeps_scheduler import file_io, utils
from peeps_scheduler.data_manager import get_data_manager
from peeps_scheduler.models import EventSequence, Peep, Role, SwitchPreference
from peeps_scheduler.topic_assignment import assign_topics_to_events
from peeps_scheduler.validation.period import PeriodData


class Scheduler:
    def __init__(
        self,
        period_data: PeriodData,
        data_folder,
        max_events: int = constants.DEFAULT_MAX_EVENTS,
        interactive=True,
        sequence_choice=0,
    ):
        self.period_data = period_data
        self.data_folder = data_folder
        self.max_events = max_events
        self.interactive = interactive
        self.sequence_choice = (
            sequence_choice  # Which tied sequence to auto-select in non-interactive mode
        )
        self.data_manager = get_data_manager()
        self.partnership_requests = period_data.partnership_requests

        # Ensure period directory exists
        self.period_path = self.data_manager.ensure_period_exists(data_folder)
        self.result_json = (self.period_path / "results.json").as_posix()
        self.target_max = None  # max per role used for each run

    def sanitize_events(self, events, peeps):
        """Sanitize events to ensure there are enough leaders and followers to fill roles."""
        valid_events = []
        removed_events = []
        for event in events:
            num_leaders = sum(
                1 for peep in peeps if event in peep.availability and peep.role == Role.LEADER
            )
            num_followers = sum(
                1 for peep in peeps if event in peep.availability and peep.role == Role.FOLLOWER
            )

            if num_leaders >= constants.ABS_MIN_ROLE and num_followers >= constants.ABS_MIN_ROLE:
                valid_events.append(event)
            else:
                removed_events.append(event)

        return valid_events

    def evaluate_sequence(self, sequence: EventSequence, keep_invalid=False):
        """
        Evaluates an event sequence by assigning peeps to events and updating stats.
        Respects role limits, peep availability, and switch preferences.
        """
        for event in sequence.events:
            effective_max_role = min(event.max_role, self.target_max or event.max_role)

            # Attempt to assign each peep to this event
            for peep in sequence.peeps:
                if not peep.can_attend(event):
                    continue  # Skip if unavailable, over limit, or on cooldown

                primary_role = peep.role
                secondary_role = primary_role.opposite()

                # Try assigning in primary role
                if event.num_attendees(primary_role) < effective_max_role:
                    event.add_attendee(peep, primary_role)

                # Try secondary role if flexible and primary is full
                elif (
                    peep.switch_pref == SwitchPreference.SWITCH_IF_PRIMARY_FULL
                    and event.num_attendees(secondary_role) < effective_max_role
                ):
                    event.add_attendee(peep, secondary_role)
                    logging.debug(
                        f"{peep.name} assigned in secondary role {secondary_role.name} "
                        f"(primary was full) for Event {event.id} on {event.formatted_date()}"
                    )

                # Otherwise add as alternate in primary role
                else:
                    event.add_alternate(peep, primary_role)

            # TODO: Implement advanced dual-role promotion:
            # 		- Use SWITCH_IF_PRIMARY_FULL peeps to allow a primary-role alternate into the event

            # Promote SWITCH_IF_NEEDED alternates if it enables the session to fill
            for role in [Role.LEADER, Role.FOLLOWER]:
                opposite_role = role.opposite()

                # Check if this role is underfilled
                if event.num_attendees(role) < event.min_role:
                    # Find SWITCH_IF_NEEDED alternates in opposite role who could help fill this role
                    eligible_alternates = [
                        peep
                        for peep in event.get_alternates(opposite_role)
                        if peep.switch_pref == SwitchPreference.SWITCH_IF_NEEDED
                    ]

                    # Promote them to the underfilled role until it meets min_role or we run out
                    for peep in eligible_alternates:
                        if event.num_attendees(role) >= event.min_role:
                            break  # Already filled, stop promoting

                        if event.num_attendees(role) < effective_max_role:
                            # Remove from alternate list in their primary role
                            event.remove_alternate(peep, opposite_role)
                            # Add as attendee in the underfilled role
                            event.add_attendee(peep, role)
                            logging.debug(
                                f"{peep.name} promoted from {opposite_role.name} alternate to {role.name} attendee "
                                f"(SWITCH_IF_NEEDED enables session fill) for Event {event.id} on {event.formatted_date()}"
                            )

            # Only consider events that meet the absolute minimums
            if event.meets_absolute_min():
                # Balance roles (switching or demoting extras as needed)
                event.balance_roles(effective_max_role)

                # If underfilled for event-specific duration, try to downgrade
                if not event.meets_min():
                    event.downgrade_duration()

            # Only keep event if it now meets per-duration min_role
            if event.meets_min():
                Peep.update_event_attendees(sequence.peeps, event)
                sequence.valid_events.append(event)
            else:
                if not keep_invalid:
                    event.clear_participants()

        # Remove any alternates who are now ineligible (e.g. due to attending another event)
        for event in sequence.valid_events:
            event.validate_alternates()

        # Update peep stats and compute utilization metrics
        sequence.finalize()
        sequence.calculate_partnerships_fulfilled(self.partnership_requests)

    def evaluate_all_event_sequences(self, og_peeps, og_events):
        """Generates and evaluates all possible event sequences based on peep availability and role limits."""
        event_perm = utils.generate_event_permutations(og_events)
        event_map = {event.id: event for event in og_events}
        sequences = []

        start_time = time.perf_counter()
        for perm in event_perm:
            events = [copy.deepcopy(event_map[id]) for id in perm]
            sequence = EventSequence(events, copy.deepcopy(og_peeps))
            self.evaluate_sequence(sequence)
            if sequence.valid_events:
                sequences.append(sequence)
        end_time = time.perf_counter()

        logging.debug(f"Evaluation complete. Elapsed time: {end_time - start_time:.2f}s")
        return sequences

    def remove_high_overlap_events(self, events, peeps, max_events):
        """
        Remove events that have the highest participant overlap with all other events in the list,
        until we have no more than max_events in the list. If overlap is the same, remove the lowest-weighted event.
        Returns a new list.
        """

        def find_overlapping_events(events, peeps):
            """
            Identify the event with the highest participant overlap.

            Overlap is calculated by counting the number of shared participants between each pair of events.
            If a peep is available for both event A and event B, they contribute to the overlap score for both events.
            """
            overlap_scores = {event.id: 0 for event in events}

            logging.debug("Computing event overlap...")

            # Create a lookup for peep availability
            peep_event_map = {peep.id: set(peep.availability) for peep in peeps}

            # Compute event overlap
            for i, event_a in enumerate(events):
                for j, event_b in enumerate(events):
                    if i >= j:
                        continue  # Avoid redundant checks

                    # Count shared peeps who are available for both events
                    shared_peeps = sum(
                        1
                        for peep in peeps
                        if event_a in peep_event_map[peep.id] and event_b in peep_event_map[peep.id]
                    )

                    overlap_scores[event_a.id] += shared_peeps
                    overlap_scores[event_b.id] += shared_peeps

            logging.debug(f"Overlap scores: {overlap_scores}")
            return overlap_scores

        def find_event_to_remove(events, peeps):
            """
            Find the event with the highest overlap. If there's a tie, remove the event with the lowest weight.
            """
            overlap_scores = find_overlapping_events(events, peeps)
            max_overlap = max(overlap_scores.values())
            candidates = [event for event in events if overlap_scores[event.id] == max_overlap]

            logging.debug(
                f"Events with max overlap ({max_overlap}): {[event.id for event in candidates]}"
            )

            if len(candidates) == 1:
                return candidates[0]

            # Use weight as a tiebreaker
            event_weights = {
                event: sum(peep.priority for peep in peeps if event in peep.availability)
                for event in candidates
            }
            event_to_remove = min(event_weights, key=event_weights.get)

            logging.debug("Tie on overlap. Removing event based on lowest weight")
            return event_to_remove

        logging.debug(f"Initial event count: {len(events)}. Target event count: {max_events}.")
        while len(events) > max_events:
            event_to_remove = find_event_to_remove(events, peeps)
            logging.debug(
                f"Removing event: Event({event_to_remove.id}) Date: {event_to_remove.date}. Remaining events: {len(events) - 1}."
            )
            events = [event for event in events if event.id != event_to_remove.id]

        logging.debug(f"Final event count: {len(events)}.")
        return events

    def get_top_sequences(self, sequences):
        logging.debug(f"Evaluating {len(sequences)} total sequences")

        unique = EventSequence.get_unique_sequences(sequences)
        if not unique:
            return []

        # sort by each metric in order of importance
        sorted_unique = sorted(
            unique,
            key=lambda s: (
                -s.num_unique_attendees,  # Maximize how many got in
                -s.priority_fulfilled,  # Favor overdue people
                -s.mutual_unique_fulfilled,  # Mutual partnership requests (unique)
                -s.normalized_utilization,  # Capacity usage per-person
                -s.mutual_repeat_fulfilled,  # Mutual partnership repeats
                -s.one_sided_fulfilled,  # One-sided request bonus
            ),
        )

        best_unique = sorted_unique[0].num_unique_attendees
        best_priority = sorted_unique[0].priority_fulfilled
        best_mutual_unique = sorted_unique[0].mutual_unique_fulfilled
        best_util = sorted_unique[0].normalized_utilization
        best_mutual_repeat = sorted_unique[0].mutual_repeat_fulfilled
        best_one_sided = sorted_unique[0].one_sided_fulfilled

        # return all sequences tied by unique attendees
        return [
            s
            for s in sorted_unique
            if s.num_unique_attendees == best_unique
            and s.priority_fulfilled == best_priority
            and s.mutual_unique_fulfilled == best_mutual_unique
            and s.normalized_utilization == best_util
            and s.mutual_repeat_fulfilled == best_mutual_repeat
            and s.one_sided_fulfilled == best_one_sided
        ]

    def _assign_topics(self, sequence: EventSequence) -> None:
        topics = list(self.period_data.topics)
        if not topics:
            return

        # Delegate to the topic assignment module, which scores votes and avoids overlap.
        assign_topics_to_events(sequence, topics)

    def _save_sequence(
        self,
        sequence: EventSequence,
    ) -> None:
        data = sequence.to_dict()
        topic_assignments = {
            event.id: event.topic for event in sequence.valid_events if event.topic is not None
        }
        if topic_assignments:
            data["topic_assignments"] = topic_assignments

        file_io.save_json(data, str(self.result_json))
        logging.info(f"Saved event sequence to {self.result_json}")

    def apply_results(self):
        """Apply attendance results to peeps, save members_updated.csv, and return updated roster."""
        fresh_peeps = self.period_data.peeps
        events = self.period_data.attendance_events

        sequence = EventSequence(events, fresh_peeps)
        sequence.valid_events = events

        # Only update actual attendees, alternates are ignored.
        for event in sequence.valid_events:
            Peep.update_event_attendees(fresh_peeps, event)
        sequence.finalize()

        has_responses = any(peep.responded for peep in fresh_peeps)
        if not has_responses:
            logging.warning(
                "No responses loaded; priority will not be updated for non-attendees who responded"
            )

        attendance_file = self.period_path / "actual_attendance.json"
        members_file = self.period_path / "members.csv"
        output_file = self.period_path / "members_updated.csv"
        logging.info(f"Applying {attendance_file} to update {members_file}")
        if has_responses:
            logging.info(f"Using responses file: {self.period_path / 'responses.csv'}")

        file_io.save_peeps_csv(sequence.peeps, output_file)
        logging.info("Updated members.csv ready for Google Sheets upload.")
        return sequence.peeps

    def _select_best_sequence(self, best_sequences):
        if len(best_sequences) == 1:
            best_sequence = best_sequences[0]
            logging.info(f"Auto-selected best sequence: {best_sequence}")
            return best_sequence

        if self.interactive:
            print(
                f"Found {len(best_sequences)} tied top sequences with {best_sequences[0].num_unique_attendees} unique attendees:"
            )
            for i, seq in enumerate(best_sequences):
                print(f"[{i}] {seq}")

            choice = input(
                f"Enter the index of the sequence to save (0-{len(best_sequences) - 1}): "
            )
            try:
                chosen_index = int(choice)
                best_sequence = best_sequences[chosen_index]
                logging.info(f"Selected {best_sequence}")
                return best_sequence
            except (ValueError, IndexError):
                logging.error("Invalid choice. No sequence was saved.")
                return None

        if self.sequence_choice < len(best_sequences):
            best_sequence = best_sequences[self.sequence_choice]
            logging.info(f"Auto-selected tied sequence {self.sequence_choice}: {best_sequence}")
        else:
            logging.warning(f"Sequence choice {self.sequence_choice} out of range, selecting first")
            best_sequence = best_sequences[0]
            logging.info(f"Auto-selected first tied sequence: {best_sequence}")
        return best_sequence

    def run(self):
        peeps = list(self.period_data.peeps)
        events = list(self.period_data.events)
        cancelled_events = list(self.period_data.cancelled_events)
        cancelled_availability = list(self.period_data.cancelled_member_availability)

        if cancelled_events:
            original_count = len(events)
            events = [event for event in events if event not in cancelled_events]
            excluded_count = original_count - len(events)
            if excluded_count > 0:
                logging.info(f"Excluding {excluded_count} cancelled event(s) from scheduling")

        if cancelled_availability:
            for entry in cancelled_availability:
                entry.peep.availability = [
                    event for event in entry.peep.availability if event not in entry.events
                ]
        responders = [p for p in peeps if p.responded]
        no_availability = [p.name for p in responders if not p.availability]
        non_responders = [p.name for p in peeps if not p.responded and p.active]
        num_available = len([p for p in responders if p.availability])
        num_active = len([p for p in peeps if p.active])

        if self.interactive:
            print(
                f"\n📋 Mini Availability Report: {len(responders)} responses /  {num_available} available / {num_active} active / {len(peeps)} total"
            )
            print(
                "  🚫  No availability:",
                ", ".join(sorted(no_availability)) if no_availability else "None",
            )
            print(
                "  ❌  Did not respond:",
                ", ".join(sorted(non_responders)) if non_responders else "None",
            )
            print()

        logging.debug("Initial Peeps")
        logging.debug(Peep.peeps_str(peeps))

        # Get all events that can be filled to the minimum
        sanitized_events = self.sanitize_events(events, peeps)
        logging.debug(f"Sanitized Events: {len(sanitized_events)}/{len(events)}")

        # If too many events, remove some
        if len(sanitized_events) > self.max_events:
            logging.warning(
                f"Too many valid events. Trimming to {self.max_events} based on overlap."
            )
            sanitized_events = self.remove_high_overlap_events(
                sanitized_events, peeps, self.max_events
            )

        # Try events with different max per role to get the *actual* best sequence.
        # Assignment is one greedy pass, and event_limit is a budget shared across the
        # sequence: an early event filled to its real max_role can spend a scarce peep's
        # only slot and drop a later event below ABS_MIN_ROLE. A lower cap leaves that
        # peep free. See test_capping_below_max_role_can_raise_num_unique_attendees.
        all_sequences = []
        for target_max in range(constants.ABS_MIN_ROLE, constants.ABS_MAX_ROLE + 1):
            self.target_max = target_max
            sequences = self.evaluate_all_event_sequences(peeps, sanitized_events)
            all_sequences.extend(sequences)

        best = self.get_top_sequences(all_sequences)
        if not best:
            logging.info("No sequence could fill any events.")
            return

        best_sequence = self._select_best_sequence(best)
        if best_sequence is None:
            return None

        if self.period_data.topics:
            self._assign_topics(best_sequence)
        self._save_sequence(best_sequence)
        logging.debug("Final Peeps:")
        logging.debug(Peep.peeps_str(best_sequence.peeps))
        return best_sequence
