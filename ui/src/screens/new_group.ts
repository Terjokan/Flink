// A new group with accepted contacts.
import { field, screenHeader, type App, type Screen } from "../app.js";
import { h } from "../dom.js";
import { t } from "../i18n.js";
import { chatScreen } from "./chat.js";
import { homeScreen } from "./home.js";

export function newGroupScreen(): Screen {
  return {
    async render(app: App) {
      const contacts = (await app.core.call("contacts", {})).filter((c) => c.state === "accepted");
      const title = h("input", { attrs: { type: "text", maxlength: "64", required: true } });
      const boxes = contacts.map((c) => {
        const box = h("input", { attrs: { type: "checkbox", value: c.id, id: `m-${c.id}` } });
        return { box, row: h("li", null, box, h("label", { attrs: { for: `m-${c.id}` } }, c.name)) };
      });
      const submit = async (ev: Event): Promise<void> => {
        ev.preventDefault();
        const members = boxes.filter((b) => b.box.checked).map((b) => b.box.value);
        if (!title.value.trim() || members.length === 0) return app.say(t("group.missing"));
        try {
          const { id } = await app.core.call("create_group", { title: title.value.trim(), members });
          app.show(chatScreen(id, title.value.trim(), true));
        } catch (e) {
          app.fail(e);
        }
      };
      return h(
        "main",
        null,
        screenHeader(t("group.title"), () => app.show(homeScreen())),
        contacts.length === 0
          ? h("p", { attrs: { class: "empty" } }, t("group.no_contacts"))
          : h(
              "form",
              { on: { submit: (ev) => void submit(ev) } },
              field("title", t("group.name"), title),
              h("fieldset", null, h("legend", null, t("group.members")), h("ul", { attrs: { class: "members" } }, ...boxes.map((b) => b.row))),
              h("button", { attrs: { type: "submit", class: "primary" } }, t("action.create_group")),
            ),
      );
    },
  };
}
