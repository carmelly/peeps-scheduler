/**
 * Builds the monthly availability form from form_spec.js, which `peeps-scheduler build-form`
 * writes (the constant FORM_SPEC). Run buildForm() from the Apps Script editor after
 * `clasp push`; the log shows the form's published and edit URLs.
 *
 * dumpForm(formId) prints an existing form as JSON in the shape of a spec, to copy its
 * wording into the template.
 */

function buildForm() {
  const spec = FORM_SPEC;
  const form = FormApp.create(spec.title);
  form.setDescription(spec.description);
  form.setCollectEmail(spec.collectEmail);
  form.setAllowResponseEdits(spec.allowResponseEdits);
  spec.items.forEach((item) => addItem_(form, item));
  if (spec.destinationSheetId) {
    form.setDestination(FormApp.DestinationType.SPREADSHEET, spec.destinationSheetId);
  }
  Logger.log("Published: %s", form.getPublishedUrl());
  Logger.log("Edit: %s", form.getEditUrl());
}

function addItem_(form, item) {
  let formItem;
  switch (item.type) {
    case "text":
      formItem = form.addTextItem();
      break;
    case "paragraph":
      formItem = form.addParagraphTextItem();
      break;
    case "radio":
      formItem = form.addMultipleChoiceItem().setChoiceValues(item.options);
      break;
    case "dropdown":
      formItem = form.addListItem().setChoiceValues(item.options);
      break;
    case "checkbox":
      formItem = form.addCheckboxItem().setChoiceValues(item.options);
      if (item.maxSelect) {
        formItem.setValidation(
          FormApp.createCheckboxValidation().requireSelectAtMost(item.maxSelect).build()
        );
      }
      break;
    default:
      throw new Error(`unknown item type "${item.type}" for "${item.title}"`);
  }
  formItem.setTitle(item.title).setRequired(item.required);
  if (item.helpText) {
    formItem.setHelpText(item.helpText);
  }
}

function dumpForm(formId) {
  const form = FormApp.openById(formId);
  const spec = {
    title: form.getTitle(),
    description: form.getDescription(),
    collectEmail: form.collectsEmail(),
    destinationSheetId: null,
    items: form.getItems().map(dumpItem_)
  };
  try {
    spec.destinationSheetId = form.getDestinationId();
  } catch (e) {
    // No destination set.
  }
  Logger.log(JSON.stringify(spec, null, 2));
}

function dumpItem_(item) {
  const dumped = {
    type: null,
    title: item.getTitle(),
    helpText: item.getHelpText(),
    required: null,
    options: [],
    maxSelect: null
  };
  switch (item.getType()) {
    case FormApp.ItemType.TEXT:
      dumped.type = "text";
      dumped.required = item.asTextItem().isRequired();
      break;
    case FormApp.ItemType.PARAGRAPH_TEXT:
      dumped.type = "paragraph";
      dumped.required = item.asParagraphTextItem().isRequired();
      break;
    case FormApp.ItemType.MULTIPLE_CHOICE: {
      const choice = item.asMultipleChoiceItem();
      dumped.type = "radio";
      dumped.required = choice.isRequired();
      dumped.options = choice.getChoices().map((c) => c.getValue());
      break;
    }
    case FormApp.ItemType.LIST: {
      const list = item.asListItem();
      dumped.type = "dropdown";
      dumped.required = list.isRequired();
      dumped.options = list.getChoices().map((c) => c.getValue());
      break;
    }
    case FormApp.ItemType.SCALE: {
      const scale = item.asScaleItem();
      dumped.type = "scale";
      dumped.required = scale.isRequired();
      for (let step = scale.getLowerBound(); step <= scale.getUpperBound(); step++) {
        dumped.options.push(String(step));
      }
      break;
    }
    case FormApp.ItemType.CHECKBOX: {
      const box = item.asCheckboxItem();
      dumped.type = "checkbox";
      dumped.required = box.isRequired();
      dumped.options = box.getChoices().map((c) => c.getValue());
      break;
    }
    default:
      dumped.type = String(item.getType());
  }
  return dumped;
}
