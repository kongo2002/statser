'use strict';

import 'uikit/dist/css/uikit.min.css';
import './style.css';
import UIkit from 'uikit';
import Icons from 'uikit/dist/js/uikit-icons';

// load uikit icons
UIkit.use(Icons);

// load elm application
import { Elm } from './Main.elm';
var app = Elm.Main.init({
  node: document.querySelector('main'),
  flags: {}
});

// subscription for uikit's notification
app.ports.notification.subscribe(function(data) {
  var message = data[0];
  var status = data[1];

  UIkit.notification({
    message: message,
    status: status,
    pos: 'top-right',
    timeout: 5000
  });
});

// vim: et sw=2 sts=2
